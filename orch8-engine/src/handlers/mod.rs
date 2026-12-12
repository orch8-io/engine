pub mod ab_split;
pub mod activepieces;
pub mod agent;
pub mod approval_links;
pub mod blob;
pub mod builtin;
pub mod cancellation_scope;
pub(crate) mod composite_retry;
#[cfg(feature = "email")]
pub mod email;
pub mod emit_event;
pub mod for_each;
pub mod grpc_plugin;
pub mod human_review;
pub mod jev;
pub mod llm;
pub mod loop_block;
pub mod mcp;
pub mod memory;
pub mod notify;
pub mod parallel;
pub mod param_resolve;
pub mod query_instance;
mod resolution;
pub use resolution::{HandlerLookup, HandlerResolver, ResolvedHandler};
pub mod race;
pub mod router;
pub mod saga;
pub mod self_modify;
pub mod send_signal;
pub mod step;
pub mod step_block;
pub(crate) mod step_deferral;
pub mod step_dispatch;
pub mod tool_call;
pub mod try_catch;
pub mod util;
pub mod wait_for_event;
pub mod wasm_plugin;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use orch8_storage::StorageBackend;
use orch8_types::context::ExecutionContext;
use orch8_types::error::StepError;
use orch8_types::ids::{BlockId, InstanceId, TenantId};
use orch8_types::sequence::HumanInputDef;

use crate::circuit_breaker::CircuitBreakerRegistry;

/// Supported out-of-process step protocols.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PluginKind {
    ActivePieces,
    Grpc,
    Wasm,
}

impl PluginKind {
    /// Classify a handler once at the execution boundary.
    #[must_use]
    pub(crate) fn detect(handler: &str) -> Option<Self> {
        if activepieces::is_ap_handler(handler) {
            Some(Self::ActivePieces)
        } else if grpc_plugin::is_grpc_handler(handler) {
            Some(Self::Grpc)
        } else if wasm_plugin::is_wasm_handler(handler) {
            Some(Self::Wasm)
        } else {
            None
        }
    }
}

/// Step handlers are plain async functions. No activity ceremony.
pub type StepHandler = Box<
    dyn Fn(
            StepContext,
        ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, StepError>> + Send>>
        + Send
        + Sync,
>;

pub use crate::effect_guard::EffectAdmission;

/// Context passed to step handlers during execution.
///
/// Cheaply cloneable — the `storage` handle is an `Arc`, `context` is an
/// `Arc<ExecutionContext>` (handlers only ever read it; the scheduler is the
/// sole writer, and does so on its own owned copy), and the remaining fields
/// are newtype wrappers / small JSON / POD.
#[derive(Clone)]
pub struct StepContext {
    /// Opaque single-use durable effect admission for deferred native handlers.
    /// Ordinary/direct contexts use None. Never synthesize this from JSON.
    pub effect_admission: Option<EffectAdmission>,
    /// Original scheduler claim for ordinary step execution. Independent cleanup
    /// hooks, explicit direct calls and remote scratch stores use None.
    pub claim_token: Option<chrono::DateTime<chrono::Utc>>,
    pub instance_id: InstanceId,
    pub tenant_id: TenantId,
    pub block_id: BlockId,
    pub params: serde_json::Value,
    pub context: Arc<ExecutionContext>,
    pub attempt: u32,
    /// Storage handle for handlers that need direct storage access
    /// (e.g. `emit_event`, `send_signal`, `query_instance`). Handlers that
    /// don't need storage simply ignore this field.
    pub storage: Arc<dyn StorageBackend>,
    /// Cloned from `StepDef::wait_for_input` at dispatch time. Consumed by
    /// `human_review` so the notification payload can expose the resolved
    /// choice list to the UI. All other handlers ignore it.
    pub wait_for_input: Option<HumanInputDef>,
}

impl StepContext {
    /// Revalidate the initiating running claim before another external phase.
    /// This preflight cannot interrupt an already-admitted external operation.
    pub async fn verify_claim(&self) -> Result<(), StepError> {
        if let Some(token) = self.claim_token
            && !self
                .storage
                .verify_instance_claim(self.instance_id, &self.tenant_id, token)
                .await
                .map_err(|error| state_storage_error(&error))?
        {
            return Err(StepError::ClaimLost);
        }
        Ok(())
    }

    /// Read this instance's KV state under its original claim when supplied.
    pub async fn get_state(&self, key: &str) -> Result<Option<serde_json::Value>, StepError> {
        if let Some(token) = self.claim_token {
            match async {
                self.storage
                    .resources()?
                    .get_instance_kv_claimed(self.instance_id, &self.tenant_id, key, token)
                    .await
            }
            .await
            .map_err(|error| state_storage_error(&error))?
            {
                orch8_storage::ClaimedRead::Lost => Err(StepError::ClaimLost),
                orch8_storage::ClaimedRead::Value(value) => Ok(value),
            }
        } else {
            async {
                self.storage
                    .resources()?
                    .get_instance_kv(self.instance_id, key)
                    .await
            }
            .await
            .map_err(|error| state_storage_error(&error))
        }
    }

    /// Mutate this instance's KV state under the original execution claim.
    pub async fn set_state(&self, key: &str, value: &serde_json::Value) -> Result<(), StepError> {
        if let Some(instance) = self
            .storage
            .get_instance(self.instance_id)
            .await
            .map_err(|error| state_storage_error(&error))?
            && let Some(sequence) = self
                .storage
                .get_sequence(instance.sequence_id)
                .await
                .map_err(|error| state_storage_error(&error))?
            && let Some(schema) = sequence.state_schema()
        {
            crate::input_schema::validate_state_write(schema, key, value)?;
        }
        if let Some(token) = self.claim_token {
            if !async {
                self.storage
                    .resources()?
                    .set_instance_kv_claimed(self.instance_id, key, value, token)
                    .await
            }
            .await
            .map_err(|error| state_storage_error(&error))?
            {
                return Err(StepError::ClaimLost);
            }
        } else {
            async {
                self.storage
                    .resources()?
                    .set_instance_kv(self.instance_id, key, value)
                    .await
            }
            .await
            .map_err(|error| state_storage_error(&error))?;
        }
        Ok(())
    }

    /// Delete this instance's KV state under the original execution claim.
    pub async fn delete_state(&self, key: &str) -> Result<(), StepError> {
        if let Some(token) = self.claim_token {
            if !async {
                self.storage
                    .resources()?
                    .delete_instance_kv_claimed(self.instance_id, key, token)
                    .await
            }
            .await
            .map_err(|error| state_storage_error(&error))?
            {
                return Err(StepError::ClaimLost);
            }
        } else {
            async {
                self.storage
                    .resources()?
                    .delete_instance_kv(self.instance_id, key)
                    .await
            }
            .await
            .map_err(|error| state_storage_error(&error))?;
        }
        Ok(())
    }

    /// True when this instance is running in dry-run mode. Side-effecting
    /// handlers consult this and, when set, skip their real effect (HTTP/LLM
    /// call, signal, child-instance spawn, memory write, block injection, …)
    /// and return a stub output tagged `"dry_run": true`. Control-flow and
    /// templating run unchanged. The flag lives in the per-instance
    /// `RuntimeContext`, so it survives checkpoint/replay and is uniform across
    /// every dispatch path.
    #[must_use]
    pub fn is_dry_run(&self) -> bool {
        self.context.runtime.dry_run
    }
}

fn state_storage_error(error: &orch8_types::error::StorageError) -> StepError {
    let message = format!("instance state storage error: {error}");
    if error.is_transient() {
        StepError::Retryable {
            message,
            details: None,
        }
    } else {
        StepError::Permanent {
            message,
            details: None,
        }
    }
}

/// An owned native invocation that has reserved admission but has not entered
/// host code. Dropping it before polling releases its reservation.
pub type PreparedStep = Pin<Box<dyn Future<Output = Result<serde_json::Value, StepError>> + Send>>;
type StepPreparation = Box<
    dyn Fn(
            StepContext,
            Option<crate::remote_worker::lease::LeaseAuthority>,
        ) -> Result<PreparedStep, StepError>
        + Send
        + Sync,
>;

/// Registry of named step handlers.
///
/// Supports mock overrides for testing: when a mock is registered for a handler
/// name, it takes precedence over the real handler.
pub struct HandlerRegistry {
    handlers: HashMap<Arc<str>, StepHandler>,
    storage_free_builtins: HashSet<Arc<str>>,
    deferred_effect_handlers: HashSet<Arc<str>>,
    prepared_handlers: HashMap<Arc<str>, StepPreparation>,
    resolver: Option<Arc<dyn HandlerResolver>>,
    /// Mock overrides. When present, `get()` returns the mock instead of the real handler.
    mocks: HashMap<Arc<str>, StepHandler>,
    /// Optional circuit breaker registry. When present, step dispatch sites
    /// (fast path in `scheduler::step_exec` and tree path in
    /// `handlers::step_block`) consult it before invoking a handler and record
    /// success/failure after the call. Absent in tests that don't exercise
    /// reliability behaviour so the breaker doesn't interfere with other
    /// assertions.
    circuit_breakers: Option<Arc<CircuitBreakerRegistry>>,
    provenance_key: Option<Arc<(String, ed25519_dalek::SigningKey)>>,
    /// Handler allowlist for sub-tenant-owned sequences (see
    /// [`crate::embed_sandbox`]). Defaults to the conservative built-in set.
    embed_sandbox: Arc<crate::embed_sandbox::SandboxPolicy>,
}

impl HandlerRegistry {
    pub fn new() -> Self {
        Self {
            handlers: HashMap::new(),
            storage_free_builtins: HashSet::new(),
            deferred_effect_handlers: HashSet::new(),
            prepared_handlers: HashMap::new(),
            resolver: None,
            mocks: HashMap::new(),
            circuit_breakers: None,
            provenance_key: None,
            embed_sandbox: Arc::new(crate::embed_sandbox::SandboxPolicy::default()),
        }
    }

    /// Install the server's provenance signer for durable worker-report recovery.
    #[must_use]
    pub fn with_provenance_signer(
        mut self,
        key_id: String,
        key: ed25519_dalek::SigningKey,
    ) -> Self {
        self.provenance_key = Some(Arc::new((key_id, key)));
        self
    }
    pub fn provenance_signer(&self) -> Option<crate::provenance::ProvenanceSigner<'_>> {
        self.provenance_key
            .as_ref()
            .map(|key| crate::provenance::ProvenanceSigner {
                key_id: &key.0,
                signing_key: &key.1,
            })
    }

    /// Install the sub-tenant sandbox policy (`[embed] sandbox_handlers`).
    #[must_use]
    pub fn with_embed_sandbox(mut self, policy: crate::embed_sandbox::SandboxPolicy) -> Self {
        self.embed_sandbox = Arc::new(policy);
        self
    }

    /// The sandbox policy for sub-tenant-owned sequences.
    #[must_use]
    pub fn embed_sandbox(&self) -> &crate::embed_sandbox::SandboxPolicy {
        &self.embed_sandbox
    }

    /// Builder-style setter that installs a circuit breaker registry. The
    /// step dispatch sites call [`Self::circuit_breakers`] to obtain it; if
    /// unset, breaker checks are silently skipped (closed-by-default).
    #[must_use]
    pub fn with_circuit_breakers(mut self, registry: Arc<CircuitBreakerRegistry>) -> Self {
        self.circuit_breakers = Some(registry);
        self
    }

    /// Return the installed circuit breaker registry, if any.
    pub const fn circuit_breakers(&self) -> Option<&Arc<CircuitBreakerRegistry>> {
        self.circuit_breakers.as_ref()
    }

    /// Register a step handler by name.
    pub fn register<F, Fut>(&mut self, name: &str, handler: F)
    where
        F: Fn(StepContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, StepError>> + Send + 'static,
    {
        self.storage_free_builtins.remove(name);
        self.deferred_effect_handlers.remove(name);
        self.prepared_handlers.remove(name);
        self.handlers
            .insert(Arc::from(name), Box::new(move |ctx| Box::pin(handler(ctx))));
    }

    // Only the built-in module may certify a closure as storage-free. Ordinary
    // registration revokes the certificate, even when overriding a builtin name.
    pub(crate) fn register_storage_free_builtin<F, Fut>(&mut self, name: &str, handler: F)
    where
        F: Fn(StepContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<serde_json::Value, StepError>> + Send + 'static,
    {
        self.register(name, handler);
        self.storage_free_builtins.insert(Arc::from(name));
    }

    pub(crate) fn storage_free_builtin(&self, name: &str) -> Option<&StepHandler> {
        (self.resolver.is_none()
            && !self.mocks.contains_key(name)
            && self.storage_free_builtins.contains(name))
        .then(|| self.handlers.get(name))
        .flatten()
    }

    /// Register a native handler that admits its opaque effect token immediately
    /// before host entry. Returning success without admission fails closed.
    pub fn register_with_deferred_effect_admission<F, Fut>(&mut self, name: &str, handler: F)
    where
        F: Fn(StepContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, StepError>> + Send + 'static,
    {
        self.register(name, handler);
        self.deferred_effect_handlers.insert(Arc::from(name));
    }

    /// Register native admission that can be reserved before a worker journals
    /// dispatch. Preparation must not call host code or start effects; those
    /// belong exclusively in the returned future when it is polled.
    pub fn register_prepared_with_deferred_effect_admission<F, Fut>(
        &mut self,
        name: &str,
        prepare: F,
    ) where
        F: Fn(StepContext) -> Result<Fut, StepError> + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, StepError>> + Send + 'static,
    {
        self.register_lease_aware_prepared_with_deferred_effect_admission(
            name,
            move |ctx, _lease| prepare(ctx),
        );
    }
    /// Register a prepared native adapter that retains supervised remote lease
    /// liveness through its final physical host-entry check. None is ordinary
    /// local dispatch; workflow JSON cannot manufacture this observer.
    pub fn register_lease_aware_prepared_with_deferred_effect_admission<F, Fut>(
        &mut self,
        name: &str,
        prepare: F,
    ) where
        F: Fn(
                StepContext,
                Option<crate::remote_worker::lease::LeaseAuthority>,
            ) -> Result<Fut, StepError>
            + Send
            + Sync
            + 'static,
        Fut: Future<Output = Result<serde_json::Value, StepError>> + Send + 'static,
    {
        let prepare = Arc::new(prepare);
        let invoke = Arc::clone(&prepare);
        self.register_with_deferred_effect_admission(name, move |ctx| {
            let prepared = invoke(ctx, None);
            async move { prepared?.await }
        });
        self.prepared_handlers.insert(
            Arc::from(name),
            Box::new(move |ctx, lease| {
                prepare(ctx, lease).map(|future| Box::pin(future) as PreparedStep)
            }),
        );
    }

    /// Opt-in native reservation. Ordinary handlers and mocks return None and
    /// must be invoked at their normal execution boundary, never during preflight.
    pub fn prepare_native_handler(
        &self,
        name: &str,
        ctx: StepContext,
    ) -> Option<Result<PreparedStep, StepError>> {
        if self.mocks.contains_key(name) {
            return None;
        }
        self.prepared_handlers
            .get(name)
            .map(|prepare| prepare(ctx, None))
    }

    /// Prepare a leased native invocation without changing `StepContext`'s public
    /// shape. Lease-aware adapters must check again at physical entry.
    pub fn prepare_native_handler_with_lease(
        &self,
        name: &str,
        ctx: StepContext,
        lease: crate::remote_worker::lease::LeaseAuthority,
    ) -> Option<Result<PreparedStep, StepError>> {
        if self.mocks.contains_key(name) {
            return None;
        }
        self.prepared_handlers.get(name).map(|prepare| {
            lease.check().map_err(|_| StepError::ClaimLost)?;
            prepare(ctx, Some(lease))
        })
    }

    pub(crate) fn defers_effect_admission(&self, name: &str) -> bool {
        !self.mocks.contains_key(name) && self.deferred_effect_handlers.contains(name)
    }

    /// Keep only the real handlers whose name satisfies `keep`. Embedded
    /// runtimes use this to trim [`builtin::register_builtins`] down to an
    /// allow-listed subset.
    pub fn retain_handlers(&mut self, keep: impl Fn(&str) -> bool) {
        self.handlers.retain(|name, _| keep(name));
        self.deferred_effect_handlers
            .retain(|name| self.handlers.contains_key(name));
        self.prepared_handlers
            .retain(|name, _| self.handlers.contains_key(name));
    }

    /// Look up a handler by name. Mocks take precedence over real handlers.
    pub fn get(&self, name: &str) -> Option<&StepHandler> {
        self.mocks.get(name).or_else(|| self.handlers.get(name))
    }

    pub fn contains(&self, name: &str) -> bool {
        self.mocks.contains_key(name)
            || self.handlers.contains_key(name)
            || self
                .resolver
                .as_ref()
                .is_some_and(|resolver| resolver.contains(name))
    }

    /// Return all registered handler names (both real and mock).
    pub fn handler_names(&self) -> Vec<&str> {
        let mut names: Vec<&str> = self
            .handlers
            .keys()
            .chain(self.mocks.keys())
            .map(AsRef::as_ref)
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    /// Install a mock handler that always returns a fixed JSON value.
    /// The mock takes precedence over any real handler with the same name.
    pub fn set_mock(&mut self, name: &str, response: serde_json::Value) {
        self.mocks.insert(
            Arc::from(name),
            Box::new(move |_ctx| {
                let val = response.clone();
                Box::pin(async move { Ok(val) })
            }),
        );
    }

    /// Install a mock handler that always fails with a given error.
    /// If `retryable` is true, returns `StepError::Retryable`; otherwise `StepError::Permanent`.
    pub fn set_mock_error(&mut self, name: &str, message: String, retryable: bool) {
        self.mocks.insert(
            Arc::from(name),
            Box::new(move |_ctx| {
                let msg = message.clone();
                Box::pin(async move {
                    if retryable {
                        Err(StepError::Retryable {
                            message: msg,
                            details: None,
                        })
                    } else {
                        Err(StepError::Permanent {
                            message: msg,
                            details: None,
                        })
                    }
                })
            }),
        );
    }

    /// Install a mock handler with a custom function (for stateful mocks, delays, etc.).
    pub fn set_mock_fn<F, Fut>(&mut self, name: &str, handler: F)
    where
        F: Fn(StepContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, StepError>> + Send + 'static,
    {
        self.mocks
            .insert(Arc::from(name), Box::new(move |ctx| Box::pin(handler(ctx))));
    }

    /// Remove a single mock, restoring the real handler.
    pub fn clear_mock(&mut self, name: &str) {
        self.mocks.remove(name);
    }

    /// Remove all mocks, restoring all real handlers.
    pub fn clear_all_mocks(&mut self) {
        self.mocks.clear();
    }

    /// Returns true if any mocks are installed.
    pub fn has_mocks(&self) -> bool {
        !self.mocks.is_empty()
    }
}

impl Default for HandlerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod preparation;

    async fn mk_test_storage() -> Arc<dyn StorageBackend> {
        Arc::new(
            orch8_storage::sqlite::SqliteStorage::in_memory()
                .await
                .unwrap(),
        )
    }

    fn mk_ctx(storage: Arc<dyn StorageBackend>) -> StepContext {
        StepContext {
            effect_admission: None,
            claim_token: None,
            instance_id: InstanceId::new(),
            tenant_id: TenantId::unchecked("t"),
            block_id: BlockId::new("step_1"),
            params: serde_json::Value::Null,
            context: Arc::new(ExecutionContext::default()),
            attempt: 0,
            storage,
            wait_for_input: None,
        }
    }

    #[tokio::test]
    async fn register_and_invoke_handler() {
        let mut registry = HandlerRegistry::new();
        registry.register("test_step", |_ctx| async {
            Ok(serde_json::json!({"result": "ok"}))
        });

        let handler = registry.get("test_step").unwrap();
        let ctx = mk_ctx(mk_test_storage().await);
        let result = handler(ctx).await.unwrap();
        assert_eq!(result, serde_json::json!({"result": "ok"}));
    }

    #[test]
    fn missing_handler_returns_none() {
        let registry = HandlerRegistry::new();
        assert!(registry.get("nonexistent").is_none());
    }

    #[tokio::test]
    async fn is_dry_run_reflects_runtime_flag() {
        let mut ctx = mk_ctx(mk_test_storage().await);
        assert!(!ctx.is_dry_run(), "defaults to false");
        Arc::make_mut(&mut ctx.context).runtime.dry_run = true;
        assert!(ctx.is_dry_run());
    }

    #[tokio::test]
    async fn mock_overrides_real_handler() {
        let mut registry = HandlerRegistry::new();
        registry.register("my_step", |_ctx| async {
            Ok(serde_json::json!({"source": "real"}))
        });

        let storage = mk_test_storage().await;

        // Without mock, real handler runs.
        let result = registry.get("my_step").unwrap()(mk_ctx(Arc::clone(&storage)))
            .await
            .unwrap();
        assert_eq!(result["source"], "real");

        // Install mock.
        registry.set_mock("my_step", serde_json::json!({"source": "mock"}));
        let result = registry.get("my_step").unwrap()(mk_ctx(Arc::clone(&storage)))
            .await
            .unwrap();
        assert_eq!(result["source"], "mock");

        // Clear mock, real handler restored.
        registry.clear_mock("my_step");
        let result = registry.get("my_step").unwrap()(mk_ctx(Arc::clone(&storage)))
            .await
            .unwrap();
        assert_eq!(result["source"], "real");
    }

    #[tokio::test]
    async fn mock_error_handler() {
        let mut registry = HandlerRegistry::new();
        registry.set_mock_error("failing_step", "test error".into(), true);

        let ctx = mk_ctx(mk_test_storage().await);
        let result = registry.get("failing_step").unwrap()(ctx).await;
        assert!(result.is_err());
    }

    #[test]
    fn has_mocks_tracking() {
        let mut registry = HandlerRegistry::new();
        assert!(!registry.has_mocks());

        registry.set_mock("step_a", serde_json::json!({}));
        assert!(registry.has_mocks());

        registry.clear_all_mocks();
        assert!(!registry.has_mocks());
    }
}
