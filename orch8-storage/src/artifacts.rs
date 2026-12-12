//! Artifact backend — durable binary blob storage for the engine.
//!
//! Backed by [`object_store`], so the same code serves three deployments from
//! one tested implementation:
//! - **local filesystem** (`local`) — the durable default for the single
//!   binary / self-host; survives restart, participates in crash recovery.
//! - **S3-compatible** (`s3`) — AWS S3, Cloudflare R2, `MinIO`, … for cloud/scale.
//! - **in-memory** (`memory`) — **tests only**; never a production default,
//!   because losing artifacts on restart would silently break the engine's
//!   durability contract.
//!
//! Bytes live in the object store under `"<instance_id>/<artifact_id>"`; the
//! small [`ArtifactRef`] returned at store time travels in step outputs.
//! `artifacts-local` provides filesystem/memory storage without cloud clients;
//! the server `artifacts` feature additionally enables S3.

use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, path::Path};
use uuid::Uuid;

use orch8_types::artifact::{ArtifactMeta, ArtifactRef};
use orch8_types::error::StorageError;
use orch8_types::plugin::{MAX_SHARED_WASM_BYTES, WasmArtifactDigest};

fn module_prefix(tenant: &str) -> Path {
    Path::from(format!(
        "_orch8_modules/{}",
        WasmArtifactDigest::for_bytes(tenant.as_bytes()).as_str(),
    ))
}

fn module_key(tenant: &str, digest: &WasmArtifactDigest) -> Path {
    module_prefix(tenant).join(digest.as_str())
}

fn verify_module_bytes(bytes: &[u8], digest: &WasmArtifactDigest) -> Result<(), StorageError> {
    if !bytes.starts_with(b"\0asm") || WasmArtifactDigest::for_bytes(bytes) != *digest {
        return Err(StorageError::Constraint(
            "WASM artifact content does not match its address".into(),
        ));
    }
    Ok(())
}

/// Resolve an optional artifact store, or fail with the canonical permanent
/// "not configured" error. Shared by the storage backends so the message and
/// the (permanent) error variant live in exactly one place.
///
/// # Errors
/// Returns [`StorageError::Unsupported`] when no artifact backend is wired in.
pub fn require_store(
    store: Option<&Arc<ObjectArtifactStore>>,
) -> Result<&ObjectArtifactStore, StorageError> {
    store
        .map(Arc::as_ref)
        .ok_or_else(|| StorageError::Unsupported("artifact storage is not configured".into()))
}

/// Configuration for an S3-compatible artifact backend.
#[derive(Clone, Default)]
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    /// Custom endpoint for non-AWS providers (R2/`MinIO`). Empty → AWS default.
    pub endpoint: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    /// Allow plain HTTP (e.g. local `MinIO`). Production S3/R2 use HTTPS.
    pub allow_http: bool,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field("allow_http", &self.allow_http)
            .finish()
    }
}

/// Durable artifact store over an `object_store` backend.
#[derive(Clone)]
pub struct ObjectArtifactStore {
    store: Arc<dyn ObjectStore>,
}

impl std::fmt::Debug for ObjectArtifactStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectArtifactStore")
            .finish_non_exhaustive()
    }
}

// Takes the error by value so it works as `.map_err(map_err)` (object_store
// methods yield an owned error). Preserve permanent backend diagnostics;
// only unclassified operational failures retain the retryable fallback.
#[allow(clippy::needless_pass_by_value)]
fn map_err(e: object_store::Error) -> StorageError {
    let message = format!("artifact backend: {e}");
    match e {
        object_store::Error::NotFound { path, .. } => StorageError::NotFound {
            entity: "artifact",
            id: path,
        },
        object_store::Error::InvalidPath { .. } => StorageError::Constraint(message),
        object_store::Error::AlreadyExists { .. }
        | object_store::Error::Precondition { .. }
        | object_store::Error::NotModified { .. } => StorageError::Conflict(message),
        object_store::Error::NotSupported { .. }
        | object_store::Error::NotImplemented { .. }
        | object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. }
        | object_store::Error::UnknownConfigurationKey { .. } => StorageError::Unsupported(message),
        _ => StorageError::Backend(message),
    }
}

impl ObjectArtifactStore {
    /// In-memory backend. **Tests/dev only** — not durable across restarts.
    #[must_use]
    pub fn memory() -> Self {
        Self {
            store: Arc::new(object_store::memory::InMemory::new()),
        }
    }

    /// Local-filesystem backend rooted at `path` (created if missing).
    ///
    /// # Errors
    /// Returns an error if the directory cannot be created or opened.
    pub fn local(path: &str) -> Result<Self, StorageError> {
        std::fs::create_dir_all(path)
            .map_err(|e| StorageError::Unsupported(format!("artifact dir {path}: {e}")))?;
        let fs = object_store::local::LocalFileSystem::new_with_prefix(path).map_err(map_err)?;
        Ok(Self {
            store: Arc::new(fs),
        })
    }

    /// S3-compatible backend (AWS S3 / Cloudflare R2 / `MinIO`).
    ///
    /// # Errors
    /// Returns an error if the client cannot be constructed from `cfg`.
    #[cfg(feature = "artifacts")]
    pub fn s3(cfg: &S3Config) -> Result<Self, StorageError> {
        let mut builder = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name(&cfg.bucket)
            .with_access_key_id(&cfg.access_key_id)
            .with_secret_access_key(&cfg.secret_access_key)
            .with_allow_http(cfg.allow_http);
        if !cfg.region.is_empty() {
            builder = builder.with_region(&cfg.region);
        }
        if !cfg.endpoint.is_empty() {
            builder = builder.with_endpoint(&cfg.endpoint);
        }
        let s3 = builder.build().map_err(map_err)?;
        Ok(Self {
            store: Arc::new(s3),
        })
    }

    /// Wrap an arbitrary `object_store` backend (used by tests / advanced setups).
    #[must_use]
    pub fn from_store(store: Arc<dyn ObjectStore>) -> Self {
        Self { store }
    }

    fn object_key(instance_id: &str, artifact_id: &str) -> String {
        format!("{instance_id}/{artifact_id}")
    }

    /// Maximum artifact payload size. A hard cap prevents a single request from
    /// exhausting memory or object-store quota. Make configurable if needed.
    const MAX_ARTIFACT_BYTES: usize = 100 * 1024 * 1024; // 100 MiB

    /// Store `bytes` and return a durable reference. Takes owned [`Bytes`] so
    /// the buffer reqwest already allocated flows into `object_store` without a
    /// second copy.
    ///
    /// # Errors
    /// Returns an error if the write to the backend fails.
    pub async fn put(
        &self,
        instance_id: &str,
        content_type: &str,
        bytes: Bytes,
    ) -> Result<ArtifactRef, StorageError> {
        if instance_id.is_empty() {
            return Err(StorageError::Query("instance_id must not be empty".into()));
        }
        if bytes.len() > Self::MAX_ARTIFACT_BYTES {
            return Err(StorageError::Query(format!(
                "artifact size {} bytes exceeds maximum {} bytes",
                bytes.len(),
                Self::MAX_ARTIFACT_BYTES
            )));
        }
        let id = Uuid::new_v4().to_string();
        let key = Self::object_key(instance_id, &id);
        let size = bytes.len() as u64;
        self.store
            .put(&Path::from(key.clone()), PutPayload::from_bytes(bytes))
            .await
            .map_err(map_err)?;
        Ok(ArtifactRef {
            id,
            instance_id: instance_id.to_string(),
            key: key.clone(),
            content_type: content_type.to_string(),
            size,
            uri: format!("artifact://{key}"),
        })
    }

    /// Create an artifact at a caller-chosen id. Reusing the id with identical
    /// bytes is an idempotent success; reusing it with different bytes is a
    /// conflict. `PutMode::Create` makes this safe across concurrent retries.
    pub async fn put_with_id(
        &self,
        instance_id: &str,
        artifact_id: Uuid,
        content_type: &str,
        bytes: Bytes,
    ) -> Result<ArtifactRef, StorageError> {
        if instance_id.is_empty() {
            return Err(StorageError::Query("instance_id must not be empty".into()));
        }
        if bytes.len() > Self::MAX_ARTIFACT_BYTES {
            return Err(StorageError::Query(format!(
                "artifact size {} bytes exceeds maximum {} bytes",
                bytes.len(),
                Self::MAX_ARTIFACT_BYTES
            )));
        }
        let id = artifact_id.to_string();
        let key = Self::object_key(instance_id, &id);
        let path = Path::from(key.clone());
        let size = bytes.len() as u64;
        let result = self
            .store
            .put_opts(
                &path,
                PutPayload::from_bytes(bytes.clone()),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await;
        match result {
            Ok(_) => {}
            Err(object_store::Error::AlreadyExists { .. }) => {
                let existing = self
                    .store
                    .get(&path)
                    .await
                    .map_err(map_err)?
                    .bytes()
                    .await
                    .map_err(map_err)?;
                if existing != bytes {
                    return Err(StorageError::Conflict(format!(
                        "artifact upload id {artifact_id} already contains different bytes"
                    )));
                }
            }
            Err(error) => return Err(map_err(error)),
        }
        Ok(ArtifactRef {
            id,
            instance_id: instance_id.to_string(),
            key: key.clone(),
            content_type: content_type.to_string(),
            size,
            uri: format!("artifact://{key}"),
        })
    }

    /// Fetch the bytes for an artifact key. Returns `None` if absent.
    ///
    /// # Errors
    /// Returns an error on a non-not-found backend failure.
    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        match self.store.get(&Path::from(key.to_string())).await {
            Ok(res) => {
                let bytes = res.bytes().await.map_err(map_err)?;
                Ok(Some(bytes.to_vec()))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(map_err(e)),
        }
    }

    /// Publish a tenant-owned module at its full digest. Concurrent identical
    /// uploads converge on the same object.
    pub async fn put_wasm_module(
        &self,
        tenant: &str,
        digest: &WasmArtifactDigest,
        bytes: Bytes,
    ) -> Result<(), StorageError> {
        if bytes.len() > MAX_SHARED_WASM_BYTES {
            return Err(StorageError::Constraint(
                "WASM artifact exceeds the storage size limit".into(),
            ));
        }
        verify_module_bytes(&bytes, digest)?;
        let result = self
            .store
            .put_opts(
                &module_key(tenant, digest),
                PutPayload::from_bytes(bytes),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await;
        match result {
            Ok(_) => Ok(()),
            Err(object_store::Error::AlreadyExists { .. }) => {
                self.get_wasm_module(tenant, digest, MAX_SHARED_WASM_BYTES as u64)
                    .await?
                    .ok_or_else(|| {
                        StorageError::Conflict("WASM artifact disappeared during upload".into())
                    })?;
                Ok(())
            }
            Err(error) => Err(map_err(error)),
        }
    }

    /// Validate size, binary magic and digest on every shared load.
    pub async fn get_wasm_module(
        &self,
        tenant: &str,
        digest: &WasmArtifactDigest,
        limit: u64,
    ) -> Result<Option<Bytes>, StorageError> {
        let limit = limit.min(MAX_SHARED_WASM_BYTES as u64);
        let result = match self.store.get(&module_key(tenant, digest)).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(map_err(error)),
        };
        if result.meta.size > limit {
            return Err(StorageError::Constraint(
                "WASM artifact exceeds the module size limit".into(),
            ));
        }
        let bytes = result.bytes().await.map_err(map_err)?;
        if bytes.len() as u64 > limit {
            return Err(StorageError::Constraint(
                "WASM artifact exceeds the module size limit".into(),
            ));
        }
        verify_module_bytes(&bytes, digest)?;
        Ok(Some(bytes))
    }

    pub(crate) async fn old_wasm_modules(
        &self,
        tenant: &str,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<WasmArtifactDigest>, StorageError> {
        let prefix = module_prefix(tenant);
        let mut objects = self.store.list(Some(&prefix));
        let mut digests = Vec::new();
        while let Some(object) = objects.next().await {
            let object = object.map_err(map_err)?;
            if object.last_modified <= before
                && let Some(name) = object.location.filename()
                && let Ok(digest) = WasmArtifactDigest::parse(name)
                && module_key(tenant, &digest) == object.location
            {
                digests.push(digest);
            }
        }
        digests.sort_by(|left, right| left.as_str().cmp(right.as_str()));
        Ok(digests)
    }

    pub(crate) async fn delete_wasm_module(
        &self,
        tenant: &str,
        digest: &WasmArtifactDigest,
    ) -> Result<(), StorageError> {
        match self.store.delete(&module_key(tenant, digest)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(map_err(error)),
        }
    }

    pub(crate) async fn wasm_module_is_old(
        &self,
        tenant: &str,
        digest: &WasmArtifactDigest,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        match self.store.head(&module_key(tenant, digest)).await {
            Ok(meta) => Ok(meta.last_modified <= before),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(error) => Err(map_err(error)),
        }
    }

    /// Delete an artifact by key. Missing keys are treated as success.
    ///
    /// # Errors
    /// Returns an error on a non-not-found backend failure.
    pub async fn delete(&self, key: &str) -> Result<(), StorageError> {
        match self.store.delete(&Path::from(key.to_string())).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(map_err(e)),
        }
    }

    /// List metadata for all artifacts of an instance.
    ///
    /// # Errors
    /// Returns an error if the backend listing fails.
    pub async fn list(&self, instance_id: &str) -> Result<Vec<ArtifactMeta>, StorageError> {
        let prefix = Path::from(instance_id.to_string());
        let mut stream = self.store.list(Some(&prefix));
        let mut out = Vec::new();
        while let Some(meta) = stream.next().await {
            let meta = meta.map_err(map_err)?;
            out.push(ArtifactMeta {
                key: meta.location.to_string(),
                size: meta.size,
            });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OptionalCapabilities as _;

    #[tokio::test]
    async fn wasm_collection_inventory_is_tenant_scoped_and_checks_age() {
        let store = ObjectArtifactStore::memory();
        let first = Bytes::from_static(b"\0asm\x01\x00\x00\x00");
        let second = Bytes::from_static(b"\0asm\x01\x00\x00\x00\x00\x01\x00");
        let owned = WasmArtifactDigest::for_bytes(&first);
        let other = WasmArtifactDigest::for_bytes(&second);
        store.put_wasm_module("owner", &owned, first).await.unwrap();
        store
            .put_wasm_module("other", &other, second)
            .await
            .unwrap();
        let now = chrono::Utc::now();
        assert!(
            store
                .old_wasm_modules("owner", now - chrono::Duration::hours(1))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .old_wasm_modules("owner", now + chrono::Duration::hours(1))
                .await
                .unwrap(),
            vec![owned]
        );
    }

    #[tokio::test]
    async fn module_addresses_are_tenant_scoped_and_reject_corruption() {
        let store = ObjectArtifactStore::memory();
        let module = Bytes::from_static(b"\0asm\x01\x00\x00\x00");
        let digest = WasmArtifactDigest::for_bytes(&module);
        store
            .put_wasm_module("tenant-a", &digest, module.clone())
            .await
            .unwrap();
        store
            .put_wasm_module("tenant-a", &digest, module.clone())
            .await
            .unwrap();
        assert_eq!(
            store
                .get_wasm_module("tenant-a", &digest, 64)
                .await
                .unwrap(),
            Some(module)
        );
        assert!(
            store
                .get_wasm_module("tenant-b", &digest, 64)
                .await
                .unwrap()
                .is_none()
        );
        assert!(store.get_wasm_module("tenant-a", &digest, 4).await.is_err());
        store
            .store
            .put(
                &module_key("tenant-a", &digest),
                PutPayload::from_bytes(Bytes::from_static(b"\0asm\x00\x00\x00\x00")),
            )
            .await
            .unwrap();
        assert!(
            store
                .get_wasm_module("tenant-a", &digest, 64)
                .await
                .is_err()
        );
    }

    #[test]
    fn backend_error_mapping_preserves_retryability() {
        let error_source = || Box::new(std::io::Error::other("fixture"));
        for error in [
            object_store::Error::PermissionDenied {
                path: "artifact".into(),
                source: error_source(),
            },
            object_store::Error::Unauthenticated {
                path: "artifact".into(),
                source: error_source(),
            },
            object_store::Error::NotSupported {
                source: error_source(),
            },
            object_store::Error::NotImplemented {
                operation: "put".into(),
                implementer: "fixture".into(),
            },
            object_store::Error::UnknownConfigurationKey {
                store: "fixture",
                key: "unknown".into(),
            },
        ] {
            let mapped = map_err(error);
            assert!(matches!(mapped, StorageError::Unsupported(_)));
            assert!(!mapped.is_transient());
        }
        for error in [
            object_store::Error::AlreadyExists {
                path: "artifact".into(),
                source: error_source(),
            },
            object_store::Error::Precondition {
                path: "artifact".into(),
                source: error_source(),
            },
            object_store::Error::NotModified {
                path: "artifact".into(),
                source: error_source(),
            },
        ] {
            assert!(matches!(map_err(error), StorageError::Conflict(_)));
        }
        assert!(matches!(map_err(object_store::Error::NotFound {
            path: "artifact".into(), source: error_source(),
        }), StorageError::NotFound { entity: "artifact", id } if id == "artifact"));
        assert!(
            map_err(object_store::Error::Generic {
                store: "fixture",
                source: error_source(),
            })
            .is_transient()
        );
    }

    async fn roundtrip(store: ObjectArtifactStore) {
        let r = store
            .put("inst1", "text/plain", Bytes::from_static(b"hello"))
            .await
            .unwrap();
        assert_eq!(r.instance_id, "inst1");
        assert_eq!(r.content_type, "text/plain");
        assert_eq!(r.size, 5);
        assert_eq!(r.key, format!("inst1/{}", r.id));
        assert_eq!(r.uri, format!("artifact://{}", r.key));

        let got = store.get(&r.key).await.unwrap();
        assert_eq!(got.as_deref(), Some(&b"hello"[..]));

        let listed = store.list("inst1").await.unwrap();
        assert!(listed.iter().any(|m| m.key == r.key && m.size == 5));

        store.delete(&r.key).await.unwrap();
        assert!(store.get(&r.key).await.unwrap().is_none());
        // Deleting a missing key is a no-op.
        store.delete(&r.key).await.unwrap();
    }

    #[tokio::test]
    async fn memory_backend_roundtrip() {
        roundtrip(ObjectArtifactStore::memory()).await;
    }

    #[tokio::test]
    async fn local_backend_roundtrip() {
        let dir = std::env::temp_dir().join(format!("orch8-art-{}", Uuid::new_v4()));
        let store = ObjectArtifactStore::local(dir.to_str().unwrap()).unwrap();
        roundtrip(store).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn get_missing_returns_none() {
        let store = ObjectArtifactStore::memory();
        assert!(store.get("inst1/nope").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn deterministic_put_is_idempotent_and_rejects_changed_bytes() {
        let store = ObjectArtifactStore::memory();
        let id = Uuid::new_v4();
        let first = store
            .put_with_id("inst1", id, "text/plain", Bytes::from_static(b"same"))
            .await
            .unwrap();
        let retry = store
            .put_with_id("inst1", id, "text/plain", Bytes::from_static(b"same"))
            .await
            .unwrap();
        assert_eq!(first, retry);
        let conflict = store
            .put_with_id("inst1", id, "text/plain", Bytes::from_static(b"changed"))
            .await
            .unwrap_err();
        assert!(matches!(conflict, StorageError::Conflict(_)));
    }

    #[tokio::test]
    async fn list_scopes_to_instance() {
        let store = ObjectArtifactStore::memory();
        store
            .put("instA", "text/plain", Bytes::from_static(b"a"))
            .await
            .unwrap();
        store
            .put("instB", "text/plain", Bytes::from_static(b"b"))
            .await
            .unwrap();
        let a = store.list("instA").await.unwrap();
        assert_eq!(a.len(), 1);
        let b = store.list("instB").await.unwrap();
        assert_eq!(b.len(), 1);
    }

    #[cfg(feature = "artifacts")]
    #[test]
    fn s3_backend_builds_from_config() {
        // Construction only — no network. Proves the config → client path.
        let store = ObjectArtifactStore::s3(&S3Config {
            bucket: "my-bucket".into(),
            region: "us-east-1".into(),
            endpoint: "https://example.r2.cloudflarestorage.com".into(),
            access_key_id: "ak".into(),
            secret_access_key: "sk".into(),
            allow_http: false,
        });
        assert!(store.is_ok(), "S3 client should build: {:?}", store.err());
    }

    #[tokio::test]
    async fn put_rejects_oversized_artifact() {
        let store = ObjectArtifactStore::memory();
        let huge = Bytes::from(vec![0u8; ObjectArtifactStore::MAX_ARTIFACT_BYTES + 1]);
        let err = store
            .put("i-123", "application/octet-stream", huge)
            .await
            .expect_err("oversized artifact must be rejected");
        assert!(err.to_string().contains("exceeds maximum"));
    }

    #[tokio::test]
    async fn put_rejects_empty_instance_id() {
        let store = ObjectArtifactStore::memory();
        let err = store
            .put("", "text/plain", Bytes::from_static(b"x"))
            .await
            .expect_err("empty instance_id must be rejected");
        assert!(err.to_string().contains("instance_id"));
    }

    #[test]
    fn debug_does_not_leak_internals() {
        let s = format!("{:?}", ObjectArtifactStore::memory());
        assert!(s.contains("ObjectArtifactStore"));
    }

    #[tokio::test]
    async fn delete_instance_artifacts_removes_all_blobs() {
        use orch8_types::ids::InstanceId;

        let storage = crate::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap()
            .with_artifact_store(Arc::new(ObjectArtifactStore::memory()));
        let inst = InstanceId::new();
        let other = InstanceId::new();
        async {
            storage
                .resources()?
                .put_artifact(inst, "text/plain", Bytes::from_static(b"a"))
                .await
        }
        .await
        .unwrap();
        async {
            storage
                .resources()?
                .put_artifact(inst, "text/plain", Bytes::from_static(b"b"))
                .await
        }
        .await
        .unwrap();
        async {
            storage
                .resources()?
                .put_artifact(other, "text/plain", Bytes::from_static(b"c"))
                .await
        }
        .await
        .unwrap();

        let removed = async { storage.resources()?.delete_instance_artifacts(inst).await }
            .await
            .unwrap();
        assert_eq!(removed, 2);
        assert!(
            async { storage.resources()?.list_artifacts(inst).await }
                .await
                .unwrap()
                .is_empty()
        );
        // Other instances are untouched.
        assert_eq!(
            async { storage.resources()?.list_artifacts(other).await }
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn artifact_gc_candidate_lifecycle() {
        use crate::InstanceStore;
        use orch8_types::context::ExecutionContext;
        use orch8_types::ids::{InstanceId, Namespace, SequenceId, TenantId};
        use orch8_types::instance::{InstanceState, Priority, TaskInstance};

        let storage = crate::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap()
            .with_artifact_store(Arc::new(ObjectArtifactStore::memory()));

        let resources = storage.resources().unwrap();
        let mk = |state: InstanceState| {
            let now = chrono::Utc::now();
            TaskInstance {
                claimed_at: None,
                sub_tenant: None,
                id: InstanceId::new(),
                sequence_id: SequenceId::new(),
                tenant_id: TenantId::unchecked("t"),
                namespace: Namespace::new("default"),
                state,
                next_fire_at: Some(now),
                priority: Priority::Normal,
                timezone: "UTC".into(),
                metadata: serde_json::json!({}),
                context: ExecutionContext::default(),
                concurrency_key: None,
                max_concurrency: None,
                idempotency_key: None,
                session_id: None,
                parent_instance_id: None,
                budget: None,
                created_at: now,
                updated_at: now,
            }
        };

        let done = mk(InstanceState::Completed);
        let running = mk(InstanceState::Running);
        storage.create_instance(&done).await.unwrap();
        storage.create_instance(&running).await.unwrap();
        resources
            .put_artifact(done.id, "text/plain", Bytes::from_static(b"x"))
            .await
            .unwrap();
        resources
            .put_artifact(running.id, "text/plain", Bytes::from_static(b"y"))
            .await
            .unwrap();

        // Future cutoff so both instances are "old enough"; only the terminal
        // one is a candidate.
        let cutoff = chrono::Utc::now() + chrono::Duration::hours(1);
        let cands = resources
            .list_artifact_gc_candidates(cutoff, 100)
            .await
            .unwrap();
        assert!(cands.contains(&done.id));
        assert!(
            !cands.contains(&running.id),
            "non-terminal must not be a candidate"
        );

        // Sweep the terminal instance and mark it.
        assert_eq!(
            resources.delete_instance_artifacts(done.id).await.unwrap(),
            1
        );
        resources.mark_artifacts_gced(done.id).await.unwrap();

        // Marked → no longer a candidate; its blobs are gone; the other instance
        // is untouched.
        let after = resources
            .list_artifact_gc_candidates(cutoff, 100)
            .await
            .unwrap();
        assert!(
            !after.contains(&done.id),
            "marked instance must be excluded"
        );
        assert!(resources.list_artifacts(done.id).await.unwrap().is_empty());
        assert_eq!(resources.list_artifacts(running.id).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn delete_instance_artifacts_noop_without_backend() {
        use orch8_types::ids::InstanceId;
        // No artifact store wired in → Ok(0), not an error.
        let storage = crate::sqlite::SqliteStorage::in_memory().await.unwrap();
        assert_eq!(
            async {
                storage
                    .resources()?
                    .delete_instance_artifacts(InstanceId::new())
                    .await
            }
            .await
            .unwrap(),
            0
        );
    }
}
