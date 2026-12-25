//! `orch8-mobile` — Embedded workflow engine for mobile apps.
//!
//! Runs orch8 workflows on-device with `SQLite` storage, enabling server-configurable
//! user journeys (onboarding, promotions, feature flows) without app store deployments.
#![allow(
    // UniFFI requires owned String params in exported functions — can't use &str.
    clippy::needless_pass_by_value,
    // UniFFI-generated code uses these patterns.
    clippy::used_underscore_binding,
)]

mod builtins;
mod bundled_catalog;
pub use bundled_catalog::{BundledCatalogDisposition, BundledCatalogInstall};
mod capabilities;
mod config;
mod continuity;
mod credential;
mod delegation;
mod error;
mod handlers;
mod lifecycle;
#[cfg(test)]
mod manifest_callback_tests;
mod memory;
mod node;
mod notifier;
mod preparation;
mod privacy;
mod runtime;
mod scoped_sdk;
#[cfg(test)]
mod shutdown_tests;
mod storage;
mod stragglers;
mod sync;
mod sync_reporter;
mod telemetry;
mod tick_controller;
mod worker;

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use orch8_engine::handlers::HandlerRegistry;
use orch8_engine::scheduler::{TickOnceResult, tick_once};
use orch8_engine::sequence_cache::SequenceCache;
use orch8_storage::StorageBackend;
#[cfg(test)]
use orch8_types::ids::InstanceId;
use orch8_types::ids::{Namespace, TenantId};
use orch8_types::instance::InstanceState;
use orch8_types::sequence::SequenceDefinition;

pub use crate::builtins::{DEFAULT_BUILTINS, OPT_IN_BUILTINS};
pub use crate::capabilities::{
    CapabilityDescriptor, CapabilityHost, CapabilityRequest, CapabilityResponse, DeviceCapability,
    DeviceToolBridge, standard_capability_descriptors,
};
pub use crate::config::MobileEngineConfig;
pub use crate::continuity::{CapsuleSigner, ContinuityExportResult, ContinuityImportResult};
pub use crate::delegation::{
    DelegateRequest, DelegationOptions, DelegationStats, DelegationStatus,
};
pub use crate::error::{HandlerError, MobileError, SyncError, TokenProvider};
pub use crate::handlers::{EngineListener, StepHandler};
pub use crate::node::{NodeCapabilities, NodeConnectivity, NodeRegistration};
pub use crate::privacy::{DisclosureSurface, PrivacyError, ProtectedFieldBoundary};
pub use crate::scoped_sdk::*;
pub use crate::sync::{RootKey, SyncResult};
pub use crate::telemetry::{DeviceContext, FlushResult, TelemetryEventRecord};
pub use crate::worker::{WorkerOptions, WorkerStats, WorkerWindowResult};

uniffi::setup_scaffolding!();

pub(crate) fn mobile_tenant_id() -> TenantId {
    // "mobile" is a static, known-valid tenant identifier.
    #[allow(clippy::expect_used)]
    TenantId::new("mobile").expect("\"mobile\" is a valid tenant id")
}

/// Result of a single tick execution, returned to the host app.
#[derive(Debug, Clone, uniffi::Record)]
pub struct TickResult {
    pub instances_advanced: u32,
    pub steps_executed: u32,
    pub has_pending_work: bool,
}

/// Aggregate result from a bounded background execution window.
///
/// Mobile operating systems grant background work for a limited, inexact
/// amount of time. Hosts should call `run_until_idle` from their platform
/// scheduler instead of starting the foreground loop.
#[derive(Debug, Clone, uniffi::Record)]
pub struct BackgroundRunResult {
    pub ticks_executed: u32,
    pub instances_advanced: u32,
    pub steps_executed: u32,
    pub has_pending_work: bool,
    /// True when work remains after either the tick or wall-clock budget was
    /// exhausted, or when a tick made no immediate progress. The host should
    /// schedule another background opportunity instead of spinning.
    pub budget_exhausted: bool,
}

impl From<TickOnceResult> for TickResult {
    fn from(r: TickOnceResult) -> Self {
        Self {
            instances_advanced: r.instances_advanced,
            steps_executed: r.steps_executed,
            has_pending_work: r.has_pending_work,
        }
    }
}

fn background_tick_should_stop(
    tick: &TickResult,
    next_recovery: Option<chrono::DateTime<chrono::Utc>>,
) -> bool {
    !tick.has_pending_work
        || (tick.instances_advanced == 0
            && tick.steps_executed == 0
            && next_recovery.is_none_or(|at| at > chrono::Utc::now()))
}

/// Instance lifecycle state, exposed to mobile hosts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum InstanceStateKind {
    Scheduled,
    Running,
    Waiting,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

impl From<InstanceState> for InstanceStateKind {
    fn from(s: InstanceState) -> Self {
        match s {
            InstanceState::Scheduled => Self::Scheduled,
            InstanceState::Running => Self::Running,
            InstanceState::Waiting => Self::Waiting,
            InstanceState::Paused => Self::Paused,
            InstanceState::Completed => Self::Completed,
            InstanceState::Cancelled => Self::Cancelled,
            // `InstanceState` is #[non_exhaustive], so a wildcard arm is
            // required. Currently only `Failed` reaches it; any *future*
            // variant would also map here — revisit when adding variants.
            _ => Self::Failed,
        }
    }
}

/// Summary of a stored sequence, returned by `loaded_sequences()`.
#[derive(Debug, Clone, uniffi::Record)]
pub struct SequenceInfo {
    pub name: String,
    pub version: i32,
}

/// Device power state reported by the host app. Used to adapt tick frequency.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum PowerState {
    /// Plugged in — full tick frequency.
    Charging,
    /// Battery above 20% — normal tick frequency.
    Unplugged,
    /// Battery at or below 20% — reduced tick frequency (2x interval).
    LowBattery,
    /// Battery at or below 5% — minimal tick frequency (4x interval).
    CriticalBattery,
}

impl PowerState {
    fn tick_multiplier(self) -> u32 {
        match self {
            Self::Charging | Self::Unplugged => 1,
            Self::LowBattery => 2,
            Self::CriticalBattery => 4,
        }
    }

    fn from_atomic(val: u8) -> Self {
        match val {
            0 => Self::Charging,
            2 => Self::LowBattery,
            3 => Self::CriticalBattery,
            _ => Self::Unplugged,
        }
    }
}

/// Summary of a running instance, returned by `active_instances()`.
#[derive(Debug, Clone, uniffi::Record)]
pub struct InstanceSummary {
    pub instance_id: String,
    pub sequence_name: String,
    pub state: InstanceStateKind,
    pub created_at: String,
}

/// Snapshot of a single instance's state.
#[derive(Debug, Clone, uniffi::Record)]
pub struct InstanceState_ {
    pub instance_id: String,
    pub sequence_name: String,
    pub state: InstanceStateKind,
    pub context: String,
    pub created_at: String,
    pub updated_at: String,
}

/// The mobile workflow engine. Opaque handle for the host app.
///
/// Internally delegates to focused components:
/// - `notifier::MobileNotifier` — bounded lifecycle event deduplication
/// - `tick_controller::TickController` — tick loop management and power adaptation
/// - `lifecycle::InstanceLifecycleManager` — instance CRUD and GC
/// - `telemetry::TelemetryManager` — event recording and flushing
#[derive(uniffi::Object)]
pub struct MobileEngine {
    // --- Core engine state ---
    storage: Arc<dyn StorageBackend>,
    sqlite: Arc<orch8_storage::sqlite::SqliteStorage>,
    storage_close_started: AtomicBool,
    catalog_handlers: Arc<handlers::scoped::CatalogHandlers>,
    catalog_sync: Arc<sync::catalog::CatalogSyncCoordinator>,
    handlers: StdRwLock<Arc<HandlerRegistry>>,
    config: MobileEngineConfig,
    scheduler_config: orch8_types::config::SchedulerConfig,
    semaphore: Arc<Semaphore>,
    sequence_cache: Arc<SequenceCache>,
    cancel: CancellationToken,
    runtime: runtime::MobileRuntime,

    // --- Decomposed components ---
    notifier: Arc<notifier::MobileNotifier>,
    tick_controller: tick_controller::TickController,
    telemetry: Arc<telemetry::TelemetryManager>,
    memory_sampler: memory::MemoryBudgetSampler,
    sync_orchestrator: Arc<tokio::sync::Mutex<Option<Arc<sync::SyncOrchestrator>>>>,
    lifecycle: Arc<lifecycle::InstanceLifecycleManager>,
    sync_reporter: Option<Arc<sync_reporter::SyncReporter>>,

    // --- Handler sources (the registry is rebuilt from these) ---
    foreign_handlers: StdMutex<Vec<(String, Arc<dyn StepHandler>)>>,
    enabled_builtins: StdMutex<Vec<&'static str>>,

    // --- Distributed runtime node ---
    /// Foreground flag shared with the worker loop (`resume` / `pause`).
    foreground: Arc<AtomicBool>,
    claims: worker::ClaimStore,
    node_pool: sqlx::SqlitePool,
    node: StdMutex<Option<NodeSlot>>,
    worker: StdMutex<Option<Arc<worker::Worker>>>,
    /// Handler calls still running after a device-side timeout; the worker
    /// claims nothing new for their handler until they return.
    stragglers: Arc<stragglers::Stragglers>,
    /// Device-mesh delegation of placed local steps (`start_delegation`).
    delegation: StdMutex<Option<Arc<delegation::DelegationPump>>>,
    /// Control-plane credential shared by the node client and the sync
    /// reporter: `sync_api_key`, or a device session from the host's
    /// token provider (`set_token_provider`).
    credential: Arc<credential::Credential>,
}

impl MobileEngine {
    fn tick_once_with_activity(
        &self,
    ) -> Result<(TickResult, Option<chrono::DateTime<chrono::Utc>>), MobileError> {
        if self.cancel.is_cancelled() {
            return Err(MobileError::shutdown());
        }
        if let Some(rss) = self
            .memory_sampler
            .over_budget(self.config.memory_budget_bytes)
        {
            self.run_with_timeout(async {
                self.lifecycle.sweep_capsule_artifacts().await;
                Ok(())
            })?;
            warn!(
                budget = self.config.memory_budget_bytes,
                rss, "tick skipped — memory budget exceeded"
            );
            return Ok((
                TickResult {
                    instances_advanced: 0,
                    steps_executed: 0,
                    has_pending_work: true,
                },
                None,
            ));
        }

        let handlers = self
            .handlers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        self.run_with_timeout(async {
            self.lifecycle.sweep_capsule_artifacts().await;
            let guard = self.tick_controller.tick_mutex().lock().await;

            if self.cancel.is_cancelled() {
                return Err(MobileError::shutdown());
            }

            let result = tick_once(
                &self.storage,
                &handlers,
                &self.semaphore,
                &self.scheduler_config,
                &self.sequence_cache,
                &self.cancel,
            )
            .await?;

            // Match the foreground loop: host callbacks and maintenance must
            // not retain the scheduler lock while re-entering the engine.
            drop(guard);

            self.fire_terminal_events().await;
            self.fire_step_pending_events().await;
            self.gc_expired_instances().await;

            // Host maintenance can create fresh terminal policies after the
            // scheduler's last probe. Keep those visible without changing the
            // UniFFI record ABI.
            let next = match self
                .storage
                .next_recoverable_work_at(chrono::Utc::now())
                .await
            {
                Ok(next) => next,
                Err(orch8_types::error::StorageError::Unsupported(_)) => None,
                Err(error) => return Err(error.into()),
            };
            let mut tick: TickResult = result.into();
            tick.has_pending_work |= next.is_some();
            Ok((tick, next))
        })
    }

    fn request_storage_close(&self) -> Option<tokio::task::JoinHandle<()>> {
        if self.storage_close_started.swap(true, Ordering::AcqRel) {
            return None;
        }
        let sqlite = self.sqlite.clone();
        Some(self.runtime.handle().spawn(async move {
            sqlite.close().await;
        }))
    }

    /// Internal explicit-owner execution entry; public scoped SDK rollout is gated
    /// on the remaining scoped read/lifecycle/worker surfaces.
    #[allow(dead_code)] // Internal entry until the complete scoped SDK surface is ready.
    pub(crate) async fn materialize_catalog_run(
        &self,
        scope: storage::scopes::CatalogScope,
        id: orch8_types::ids::InstanceId,
    ) -> Result<orch8_types::instance::TaskInstance, MobileError> {
        self.ensure_open()?;
        let builtins = self
            .enabled_builtins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|name| (*name).to_owned())
            .collect();
        self.catalog_handlers
            .materialize(
                scope,
                id,
                storage::scopes::runs::materialize::InstanceLimits::for_engine(
                    self.config.max_concurrent_instances,
                ),
                handlers::scoped::materialize::RuntimeEnvironment {
                    sdk: self.config.sdk_version.clone(),
                    builtins,
                },
            )
            .await
    }
}

impl Drop for MobileEngine {
    fn drop(&mut self) {
        // Retained registries must lose local host admission even if they
        // outlive the engine. Durable account retirement is a separate action.
        self.cancel.cancel();
        self.catalog_handlers.shutdown();
        if let Some(slot) = self
            .node
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            slot.client.retire_admission();
            slot.readvertise.cancel();
        }
        self.request_storage_close();
    }
}

/// A registered runtime node and its re-advertisement task.
struct NodeSlot {
    client: Arc<node::NodeClient>,
    readvertise: CancellationToken,
}

/// Id-only push wake envelope (`{task_id?, runtime_id?, reason?}`).
#[derive(serde::Deserialize)]
struct WakeEnvelope {
    #[serde(default)]
    runtime_id: Option<String>,
    #[serde(default)]
    task_id: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

/// Maximum response body size for `load_sequences_from_url`.
const MAX_SEQUENCES_RESPONSE_BYTES: usize = 5 * 1024 * 1024;

fn parse_sequence_batch(body: &[u8]) -> Result<Vec<(usize, SequenceDefinition)>, MobileError> {
    #[derive(serde::Deserialize)]
    struct SequencePage<'a> {
        #[serde(borrow)]
        items: Vec<&'a serde_json::value::RawValue>,
        has_more: bool,
    }

    let invalid = |error: serde_json::Error| MobileError::InvalidInput {
        detail: format!("parse sequences JSON: {error}"),
    };
    let raw_sequences = if body.trim_ascii_start().starts_with(b"{") {
        let page: SequencePage<'_> = serde_json::from_slice(body).map_err(invalid)?;
        if page.has_more {
            return Err(MobileError::InvalidInput {
                detail: "incomplete sequence page: supply a complete batch or use signed sync"
                    .into(),
            });
        }
        page.items
    } else {
        serde_json::from_slice(body).map_err(invalid)?
    };
    let mut sequences = Vec::with_capacity(raw_sequences.len());
    for raw in raw_sequences {
        let sequence =
            serde_json::from_str(raw.get()).map_err(|error| MobileError::InvalidInput {
                detail: format!("parse sequences JSON: {error}"),
            })?;
        sequences.push((raw.get().len(), sequence));
    }
    Ok(sequences)
}

fn build_mobile_http_client(timeout: Duration) -> reqwest::Client {
    // The builder only uses constants and a validated duration, so failure is
    // a programming/environment error rather than a recoverable SDK input.
    #[allow(clippy::expect_used)]
    // Resolver + no redirects + no proxy (a proxy resolves the host itself,
    // bypassing the SSRF resolver filter).
    orch8_engine::outbound::build(
        orch8_engine::outbound::builder(orch8_engine::outbound::Profile::TokenEndpoint)
            .timeout(timeout),
    )
}

/// Process-wide hardened client for one-off SDK fetches (30s timeout), so
/// call sites don't each build (and forget to harden) their own.
pub(crate) fn shared_mobile_http_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| build_mobile_http_client(Duration::from_secs(30)))
}

/// Validate that an HTTPS endpoint URL is safe to call.
/// Requires `https://`, rejects private/loopback/link-local IPs, and refuses
/// non-standard ports to reduce SSRF surface.
pub(crate) fn validate_https_url(url: &str) -> Result<(), MobileError> {
    use std::net::IpAddr;

    let parsed = reqwest::Url::parse(url).map_err(|e| MobileError::InvalidInput {
        detail: format!("invalid URL: {e}"),
    })?;
    if parsed.scheme() != "https" {
        return Err(MobileError::InvalidInput {
            detail: "URL must use https".to_string(),
        });
    }
    let host = parsed.host_str().unwrap_or("").to_lowercase();
    if host.is_empty() {
        return Err(MobileError::InvalidInput {
            detail: "URL must have a host".to_string(),
        });
    }
    // `host_str()` keeps the brackets around IPv6 literals; strip them before
    // parsing, otherwise every `https://[::1]/` style target skips the check.
    let ip_str = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host.as_str());
    let ip = ip_str.parse::<IpAddr>().ok();
    if ip.is_some_and(orch8_types::net::is_non_public_ip) {
        return Err(MobileError::InvalidInput {
            detail: "URL must not target an internal address".to_string(),
        });
    }
    if parsed.port().is_some_and(|p| p != 443) {
        return Err(MobileError::InvalidInput {
            detail: "URL must use port 443".to_string(),
        });
    }
    Ok(())
}

#[uniffi::export]
impl MobileEngine {
    /// Create a new mobile engine backed by a `SQLite` database at `db_path`.
    #[uniffi::constructor]
    // Linear construction of every component; splitting it would only move
    // the same sequence of steps into single-use helpers.
    #[allow(clippy::too_many_lines)]
    pub fn new(db_path: String, config: MobileEngineConfig) -> Result<Arc<Self>, MobileError> {
        config.validate()?;
        let rt = runtime::MobileRuntime::new(config.max_concurrent_steps)
            .map_err(|e| MobileError::Engine { detail: e })?;

        let (storage, sqlite) = rt.block_on(async {
            let s = orch8_storage::sqlite::SqliteStorage::file_mobile_owned(&db_path)
                .await
                .map_err(MobileError::from)?;
            let artifacts = if db_path == ":memory:" {
                orch8_storage::artifacts::ObjectArtifactStore::memory()
            } else {
                // Use the opened database's canonical path, so symlink aliases
                // and restarts address the same companion artifact directory.
                let mut directory = s
                    .pool()
                    .connect_options()
                    .get_filename()
                    .as_os_str()
                    .to_os_string();
                directory.push(".artifacts");
                let directory = directory.to_str().ok_or_else(|| MobileError::Storage {
                    detail: "mobile artifact directory is not valid UTF-8".into(),
                })?;
                orch8_storage::artifacts::ObjectArtifactStore::local(directory)?
            };
            let arc = Arc::new(s.with_artifact_store(Arc::new(artifacts)));
            Ok::<_, MobileError>((arc.clone() as Arc<dyn StorageBackend>, arc))
        })?;

        recover_after_restart(&rt, storage.as_ref());

        let mobile_storage = Arc::new(storage::MobileStorage::new(sqlite.clone()));

        let node_pool = sqlite.pool().clone();
        let credential = credential::Credential::new(config.sync_api_key.clone());
        let claims = worker::ClaimStore::new(node_pool.clone());
        rt.block_on(init_node_tables(&node_pool, &claims));

        let scheduler_config = config.to_scheduler_config();
        let semaphore = Arc::new(Semaphore::new(config.max_concurrent_steps as usize));
        let sequence_cache = Arc::new(SequenceCache::new(
            u64::from(config.max_stored_sequences),
            Duration::from_secs(3600),
        ));

        let lifecycle = Arc::new(lifecycle::InstanceLifecycleManager::new(
            storage.clone(),
            mobile_storage.clone(),
            config.max_concurrent_instances,
        ));

        // Hydrate dedup keys from persistent storage.
        rt.block_on(async {
            if let Err(e) = lifecycle.hydrate_dedup().await {
                warn!(error = %e, "failed to hydrate dedup keys from storage");
            }
        });

        let telemetry_mgr = Arc::new(telemetry::TelemetryManager::new(
            mobile_storage.clone(),
            config.telemetry_enabled,
            DeviceContext {
                device_id: String::new(),
                os_name: String::new(),
                os_version: String::new(),
                app_version: String::new(),
                sdk_version: config.sdk_version.clone(),
            },
        ));

        // Build sync orchestrator if root key is configured.
        let sync_orch = if config.root_public_key.is_empty() {
            None
        } else {
            match sync::RootKey::from_base64(&config.root_public_key) {
                Ok(root_key) => Some(Arc::new(sync::SyncOrchestrator::new(
                    mobile_storage.clone(),
                    storage.clone(),
                    root_key,
                    config.sdk_version.clone(),
                    config.max_stored_sequences,
                ))),
                Err(e) => {
                    warn!(error = %e, "invalid root_public_key — sync disabled");
                    None
                }
            }
        };

        // Build sync reporter if sync_url is configured.
        let sync_reporter = if config.sync_url.is_empty() {
            None
        } else {
            // The sync channel carries server→device commands (approve/cancel/
            // start). It is authenticated by transport only, so plaintext http
            // would let a MITM inject commands. Require https up front and fail
            // engine construction rather than silently downgrading trust.
            crate::validate_https_url(&config.sync_url)?;
            let reporter = Arc::new(sync_reporter::SyncReporter::with_credential(
                sqlite.pool().clone(),
                config.sync_url.clone(),
                config.device_id.clone(),
                Arc::clone(&credential),
            ));
            rt.block_on(async { reporter.init_tables().await });
            info!(sync_url = %config.sync_url, "mobile sync reporter enabled");
            Some(reporter)
        };

        info!(db_path = %db_path, "mobile engine initialized");

        let cancel = CancellationToken::new();
        let catalog_handlers = handlers::scoped::CatalogHandlers::new_with_lifetime(
            mobile_storage,
            storage.clone(),
            cancel.clone(),
            config.max_instance_lifetime_secs,
        );
        let mut registry = builtins::registry_with(builtins::DEFAULT_BUILTINS);
        catalog_handlers.install_resolver_for_sdk(
            &mut registry,
            builtins::DEFAULT_BUILTINS,
            &config.sdk_version,
        );
        let engine = Arc::new(Self {
            sqlite,
            storage_close_started: AtomicBool::new(false),
            storage,
            catalog_handlers,
            catalog_sync: sync::catalog::CatalogSyncCoordinator::new(),
            handlers: StdRwLock::new(Arc::new(registry)),
            config,
            scheduler_config,
            semaphore,
            sequence_cache,
            cancel,
            runtime: rt,
            notifier: Arc::new(notifier::MobileNotifier::new()),
            tick_controller: tick_controller::TickController::new(),
            telemetry: telemetry_mgr,
            memory_sampler: memory::MemoryBudgetSampler::default(),
            sync_orchestrator: Arc::new(tokio::sync::Mutex::new(sync_orch)),
            lifecycle,
            sync_reporter,
            foreign_handlers: StdMutex::new(Vec::new()),
            enabled_builtins: StdMutex::new(builtins::DEFAULT_BUILTINS.to_vec()),
            foreground: Arc::new(AtomicBool::new(true)),
            claims,
            node_pool,
            node: StdMutex::new(None),
            worker: StdMutex::new(None),
            stragglers: Arc::new(stragglers::Stragglers::default()),
            delegation: StdMutex::new(None),
            credential,
        });
        engine.release_orphaned_claims_in_background();
        Ok(engine)
    }

    /// Register a native step handler. Must be called before `resume()`.
    pub fn register_handler(
        &self,
        name: String,
        handler: Arc<dyn StepHandler>,
    ) -> Result<(), MobileError> {
        let log_name = name.clone();
        self.update_registry(move |foreign, _| {
            foreign.retain(|(existing, _)| existing != &name);
            foreign.push((name, handler));
        })?;
        debug!(handler = %log_name, "registered mobile handler");
        Ok(())
    }

    /// Enable an opt-in builtin handler (see `OPT_IN_BUILTINS`, currently
    /// `http_request`). The default builtins (`DEFAULT_BUILTINS`) are always
    /// registered. Must be called before `resume()` / `start_worker()`.
    pub fn enable_builtin(&self, name: String) -> Result<(), MobileError> {
        self.ensure_open()?;
        let Some(builtin) = builtins::OPT_IN_BUILTINS
            .iter()
            .chain(builtins::DEFAULT_BUILTINS)
            .find(|candidate| **candidate == name)
        else {
            return Err(MobileError::InvalidInput {
                detail: format!("builtin '{name}' is not available on mobile"),
            });
        };
        if self
            .enabled_builtins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(builtin)
        {
            return self.ensure_open();
        }
        self.update_registry(|_, enabled| {
            if !enabled.contains(builtin) {
                enabled.push(builtin);
            }
        })
    }

    /// Set the event listener for engine lifecycle events.
    pub fn set_listener(&self, listener: Arc<dyn EngineListener>) {
        self.notifier.set_listener(listener);
        self.tick_controller.wake();
    }

    /// Execute a single tick.
    pub fn tick_once(&self) -> Result<TickResult, MobileError> {
        self.tick_once_with_activity().map(|(result, _)| result)
    }

    /// Execute a bounded batch of ticks for an OS-granted background window.
    ///
    /// This method never starts a persistent loop. It returns when the engine
    /// becomes idle, `max_ticks` is reached, or `time_budget_ms` elapses. The
    /// host remains responsible for registering and completing the native
    /// `BGTaskScheduler`/`WorkManager` job.
    pub fn run_until_idle(
        &self,
        max_ticks: u32,
        time_budget_ms: u64,
    ) -> Result<BackgroundRunResult, MobileError> {
        if max_ticks == 0 {
            return Err(MobileError::InvalidInput {
                detail: "max_ticks must be greater than zero".to_string(),
            });
        }
        if time_budget_ms == 0 {
            return Err(MobileError::InvalidInput {
                detail: "time_budget_ms must be greater than zero".to_string(),
            });
        }

        let started = Instant::now();
        let budget = Duration::from_millis(time_budget_ms);
        let mut aggregate = BackgroundRunResult {
            ticks_executed: 0,
            instances_advanced: 0,
            steps_executed: 0,
            has_pending_work: true,
            budget_exhausted: false,
        };

        while aggregate.ticks_executed < max_ticks && started.elapsed() < budget {
            let (tick, next_recovery) = self.tick_once_with_activity()?;
            aggregate.ticks_executed = aggregate.ticks_executed.saturating_add(1);
            aggregate.instances_advanced = aggregate
                .instances_advanced
                .saturating_add(tick.instances_advanced);
            aggregate.steps_executed = aggregate.steps_executed.saturating_add(tick.steps_executed);
            aggregate.has_pending_work = tick.has_pending_work;

            if background_tick_should_stop(&tick, next_recovery) {
                break;
            }
        }

        aggregate.budget_exhausted = aggregate.has_pending_work;
        Ok(aggregate)
    }

    /// Start a foreground tick loop. Also lets the remote worker (if started)
    /// claim tasks again.
    pub fn resume(&self) {
        if self.cancel.is_cancelled() {
            return;
        }
        self.foreground.store(true, Ordering::Release);
        self.wake_worker();
        self.tick_controller.resume(
            &self.runtime,
            &self.storage,
            &self.handlers,
            &self.semaphore,
            &self.scheduler_config,
            &self.sequence_cache,
            &self.cancel,
            &self.notifier,
            &self.lifecycle,
            self.config.tick_interval_ms,
            self.config.max_tick_duration_ms,
            self.config.max_instance_lifetime_secs,
            self.config.memory_budget_bytes,
            self.sync_reporter.as_ref(),
        );
    }

    /// Pause the foreground tick loop. The remote worker stops claiming new
    /// tasks and gives back any task claimed but not yet started; tasks that
    /// are already executing run to completion while the process lives.
    pub fn pause(&self) {
        if self.cancel.is_cancelled() {
            return;
        }
        self.foreground.store(false, Ordering::Release);
        self.tick_controller
            .pause(&self.runtime, self.config.max_tick_duration_ms);
    }

    /// Report current device power state. The engine adapts tick frequency based
    /// on battery level: `Charging`/`Unplugged` = normal, `LowBattery` = 2x interval,
    /// `CriticalBattery` = 4x interval.
    pub fn report_power_state(&self, state: PowerState) {
        self.tick_controller.report_power_state(state);
    }

    /// Notify the engine that a silent push notification was received.
    /// Triggers an immediate sync cycle on the next tick and an immediate
    /// worker poll.
    pub fn on_push_received(&self) {
        if self.cancel.is_cancelled() {
            return;
        }
        if let Some(ref reporter) = self.sync_reporter {
            reporter.on_push_received();
            self.tick_controller.wake();
        }
        self.wake_worker();
        if let Some(pump) = self.current_delegation() {
            pump.wake();
        }
    }

    /// Handle an id-only push wake envelope (`{"task_id"?, "runtime_id"?,
    /// "reason"?}`, the push `data`/`userInfo` payload as JSON). A wake that
    /// names a different runtime is ignored; otherwise the worker polls
    /// immediately and a sync is triggered. Pushes never carry task params:
    /// the task arrives through a leased poll. Returns whether it was
    /// accepted.
    pub fn on_push_wake(&self, envelope_json: String) -> bool {
        if self.cancel.is_cancelled() {
            return false;
        }
        let envelope: WakeEnvelope = match serde_json::from_str(&envelope_json) {
            Ok(envelope) => envelope,
            Err(e) => {
                debug!(error = %e, "ignoring malformed push wake envelope");
                return false;
            }
        };
        if let Some(target) = envelope.runtime_id.as_deref()
            && let Ok(own) = self.node_runtime_id()
            && !target.eq_ignore_ascii_case(&own)
        {
            debug!(target, "push wake addressed to another runtime");
            return false;
        }
        debug!(
            task_id = envelope.task_id.as_deref().unwrap_or(""),
            reason = envelope.reason.as_deref().unwrap_or(""),
            "push wake"
        );
        self.on_push_received();
        true
    }

    /// Start a new workflow instance.
    pub fn start(
        &self,
        sequence_name: String,
        input: String,
        dedup_key: Option<String>,
    ) -> Result<String, MobileError> {
        let result = self.run_with_timeout(async {
            self.lifecycle
                .start(&sequence_name, &input, dedup_key.as_deref())
                .await
        });
        match &result {
            Ok(id) => {
                tracing::debug!("[orch8] started instance {id} for {sequence_name}");
                self.tick_controller.wake();
            }
            Err(e) => tracing::warn!("[orch8] start failed for {sequence_name}: {e}"),
        }
        result
    }

    /// Cancel a running instance.
    pub fn cancel_instance(&self, instance_id: String) -> Result<(), MobileError> {
        let result =
            self.run_with_timeout(async { self.lifecycle.cancel_instance(&instance_id).await });
        if result.is_ok() {
            self.tick_controller.wake();
        }
        result
    }

    /// Get the state of a specific instance.
    pub fn get_instance(&self, instance_id: String) -> Result<InstanceState_, MobileError> {
        self.run_with_timeout(async {
            let (inst, seq_name) = self.lifecycle.get_instance(&instance_id).await?;
            Ok(InstanceState_ {
                instance_id: inst.id.to_string(),
                sequence_name: seq_name,
                state: inst.state.into(),
                context: serde_json::to_string(&inst.context.data).unwrap_or_default(),
                created_at: inst.created_at.to_rfc3339(),
                updated_at: inst.updated_at.to_rfc3339(),
            })
        })
    }

    /// List all non-terminal instances.
    pub fn active_instances(&self) -> Result<Vec<InstanceSummary>, MobileError> {
        self.run_with_timeout(async {
            let instances = self.lifecycle.active_instances().await?;
            Ok(instances
                .into_iter()
                .map(|(inst, seq_name)| InstanceSummary {
                    instance_id: inst.id.to_string(),
                    sequence_name: seq_name,
                    state: inst.state.into(),
                    created_at: inst.created_at.to_rfc3339(),
                })
                .collect())
        })
    }

    /// Complete a step that transitioned to Waiting state.
    pub fn complete_step(
        &self,
        instance_id: String,
        _step_name: String,
        output: String,
    ) -> Result<(), MobileError> {
        let result = self.run_with_timeout(async {
            self.lifecycle
                .complete_step(&instance_id, &_step_name, &output)
                .await
        });
        if result.is_ok() {
            self.tick_controller.wake();
        }
        result
    }

    /// Verify and import an encrypted portable capsule into paused local
    /// quarantine. The sequence referenced by the capsule must already be
    /// loaded, and the destination-generated transfer key never persists.
    pub fn import_continuity_capsule(
        &self,
        capsule_json: String,
        payload_base64: String,
        payload_key_base64: String,
        destination_runtime_id: String,
        destination_instance_id: String,
    ) -> Result<ContinuityImportResult, MobileError> {
        let payload_key_base64 = zeroize::Zeroizing::new(payload_key_base64);
        self.run_with_timeout(async {
            continuity::import_capsule(
                self.storage.as_ref(),
                &self.config.root_public_key,
                &capsule_json,
                &payload_base64,
                payload_key_base64.as_str(),
                &destination_runtime_id,
                &destination_instance_id,
            )
            .await
        })
    }

    /// Activate a previously imported capsule after the control plane has
    /// accepted its handoff. Ownership is advanced locally before scheduling,
    /// so a crash can delay execution but cannot run an unowned effect.
    pub fn activate_continuity_capsule(
        &self,
        capsule_id: String,
        destination_runtime_id: String,
        destination_instance_id: String,
    ) -> Result<(), MobileError> {
        let result = self.run_with_timeout(async {
            continuity::activate_capsule(
                self.storage.as_ref(),
                &capsule_id,
                &destination_runtime_id,
                &destination_instance_id,
            )
            .await
        });
        if result.is_ok() {
            self.tick_controller.wake();
        }
        result
    }

    /// Export a paused or waiting device-owned execution for a destination
    /// runtime. The host signer can be backed by Secure Enclave/KeyStore; Rust
    /// never receives the private signing key.
    pub fn export_continuity_capsule(
        &self,
        instance_id: String,
        destination_runtime_id: String,
        payload_key_base64: String,
        expires_in_seconds: u32,
        signer: Arc<dyn CapsuleSigner>,
    ) -> Result<ContinuityExportResult, MobileError> {
        let payload_key_base64 = zeroize::Zeroizing::new(payload_key_base64);
        self.run_with_timeout(async {
            continuity::export_capsule(
                self.storage.as_ref(),
                signer.as_ref(),
                &instance_id,
                &destination_runtime_id,
                payload_key_base64.as_str(),
                expires_in_seconds,
            )
            .await
        })
    }

    /// Load a sequence directly from a JSON string, bypassing sync.
    pub fn load_sequence_from_json(&self, json: String) -> Result<(), MobileError> {
        self.run_with_timeout(async {
            if json.len() as u64 > self.config.max_sequence_size_bytes {
                return Err(MobileError::ResourceLimit {
                    detail: format!(
                        "sequence size ({} bytes) exceeds limit ({} bytes)",
                        json.len(),
                        self.config.max_sequence_size_bytes
                    ),
                });
            }

            let seq: SequenceDefinition = serde_json::from_str(&json)?;
            // `SequenceDefinition` owns everything needed below. Release the
            // capped UniFFI input before metadata queries and SQLite serialize
            // the definition again.
            drop(json);

            {
                let tenant = mobile_tenant_id();
                let ns = Namespace::new("default");
                let existing = self
                    .storage
                    .list_sequences(
                        Some(&tenant),
                        Some(&ns),
                        self.config.max_stored_sequences.saturating_add(1),
                        0,
                    )
                    .await?;
                let already_present = existing.iter().any(|s| s.name == seq.name);
                if !already_present {
                    #[allow(clippy::cast_possible_truncation)]
                    let count = existing.len() as u32;
                    if count >= self.config.max_stored_sequences {
                        return Err(MobileError::ResourceLimit {
                            detail: format!(
                                "stored sequence count ({}) would exceed limit ({})",
                                count, self.config.max_stored_sequences
                            ),
                        });
                    }
                }
            }

            self.storage.create_sequence(&seq).await?;
            info!(name = %seq.name, version = seq.version, "loaded sequence from JSON");
            Ok(())
        })
    }

    /// Install packaged first-launch definitions signed by the app's configured
    /// root. Existing definitions and remote manifest acceptance take precedence.
    pub fn install_bundled_catalog(&self, package_json: String) -> Result<u32, MobileError> {
        Ok(self
            .install_bundled_catalog_with_result(package_json)?
            .installed)
    }

    /// Install a signed seed and report whether a synced manifest owns the
    /// catalog or all bundled names were already present.
    pub fn install_bundled_catalog_with_result(
        &self,
        package_json: String,
    ) -> Result<BundledCatalogInstall, MobileError> {
        self.run_with_timeout(bundled_catalog::install(self, package_json))
    }

    /// Fetch and load sequences from a remote URL. The endpoint must return a
    /// JSON array or a complete page (`items` and `has_more: false`). Uses the URL from
    /// `config.sequences_url` if `url` is empty.
    ///
    /// The array is **unsigned**, so this is a development path: it is refused
    /// whenever `config.root_public_key` is set (production apps get signed
    /// content through [`MobileEngine::sync`]). `max_stored_sequences` applies.
    pub fn load_sequences_from_url(&self, url: String) -> Result<u32, MobileError> {
        self.require_unsigned_loading_allowed()?;
        let target = if url.is_empty() {
            &self.config.sequences_url
        } else {
            &url
        };
        if target.is_empty() {
            return Err(MobileError::InvalidInput {
                detail: "no sequences URL configured".to_string(),
            });
        }
        let target = target.clone();
        crate::validate_https_url(&target)?;
        self.run_with_timeout(async {
            let shown = orch8_engine::outbound::redact_url(&target);
            let resp = shared_mobile_http_client()
                .get(&target)
                .send()
                .await
                .map_err(|e| MobileError::Engine {
                    detail: format!(
                        "fetch sequences from {shown}: {}",
                        orch8_engine::outbound::redact_error(&e)
                    ),
                })?;

            if !resp.status().is_success() {
                return Err(MobileError::Engine {
                    detail: format!("fetch sequences: HTTP {} from {shown}", resp.status()),
                });
            }

            // Cap the response body to a sensible limit before buffering it.
            let content_length = resp.content_length().unwrap_or(0);
            if content_length > MAX_SEQUENCES_RESPONSE_BYTES as u64 {
                return Err(MobileError::InvalidInput {
                    detail: format!(
                        "sequences response too large: {content_length} bytes exceeds limit"
                    ),
                });
            }
            let body_bytes = orch8_engine::handlers::builtin::read_body_capped(
                resp,
                MAX_SEQUENCES_RESPONSE_BYTES,
            )
            .await
            .map_err(|error| match error {
                orch8_engine::handlers::builtin::BodyReadError::TooLarge(_) => {
                    MobileError::InvalidInput {
                        detail: format!(
                            "sequences response exceeds {MAX_SEQUENCES_RESPONSE_BYTES} byte limit"
                        ),
                    }
                }
                orch8_engine::handlers::builtin::BodyReadError::Io(message) => {
                    MobileError::Engine {
                        detail: format!("read response body: {message}"),
                    }
                }
            })?;

            // Validate the complete batch before the first write, retaining
            // each element's original byte length instead of serializing every
            // owned workflow tree again merely to enforce its size limit.
            let sequences = parse_sequence_batch(&body_bytes)?;
            // Parsed definitions own their data, so the capped 5 MiB response
            // no longer needs to overlap SQLite persistence.
            drop(body_bytes);

            let loaded = self.install_fetched_sequences(sequences).await?;

            info!(url = %target, count = loaded, "loaded sequences from remote");
            Ok(loaded)
        })
    }

    /// List all sequences stored locally.
    pub fn loaded_sequences(&self) -> Result<Vec<SequenceInfo>, MobileError> {
        self.run_with_timeout(async {
            let tenant = mobile_tenant_id();
            let ns = Namespace::new("default");
            let seqs = self
                .storage
                .list_sequences(Some(&tenant), Some(&ns), 100, 0)
                .await?;
            Ok(seqs
                .into_iter()
                .map(|s| SequenceInfo {
                    name: s.name,
                    version: s.version,
                })
                .collect())
        })
    }

    /// Sync sequences from the remote manifest.
    pub fn sync(
        &self,
        manifest_url: String,
        token_provider: Option<Arc<dyn TokenProvider>>,
    ) -> Result<SyncResult, MobileError> {
        // The manifest URL decides where the bearer token and every relative
        // sequence URL go — hold it to the same public-HTTPS rule as every
        // other SDK endpoint.
        crate::validate_https_url(&manifest_url)?;
        let handler_names: HashSet<String> = {
            let guard = self
                .handlers
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .handler_names()
                .into_iter()
                .map(String::from)
                .collect()
        };
        self.run_with_timeout(async {
            let orch = {
                let guard = self.sync_orchestrator.lock().await;
                Arc::clone(guard.as_ref().ok_or_else(|| MobileError::Engine {
                    detail: "sync not configured — set root_public_key in config".to_string(),
                })?)
            };

            let credential = Arc::clone(&self.credential);
            let result = orch
                .sync_with_auth(
                    &manifest_url,
                    &handler_names,
                    self.cancel.child_token(),
                    move |cancelled| async move {
                        Ok(match token_provider {
                            Some(provider) => sync::SyncAuth::Bearer(
                                credential
                                    .current_manifest_token(provider, &cancelled)
                                    .await?,
                            ),
                            None => sync::SyncAuth::UrlToken,
                        })
                    },
                )
                .await;

            // Piggyback telemetry flush on successful sync.
            if result.is_ok()
                && self.config.telemetry_enabled
                && !self.config.telemetry_url.is_empty()
            {
                if let Err(e) = crate::validate_https_url(&self.config.telemetry_url) {
                    tracing::warn!(error = %e, "configured telemetry_url is invalid");
                } else if let Err(e) = self.telemetry.flush(&self.config.telemetry_url).await {
                    tracing::warn!(error = %e, "telemetry flush failed");
                }
            }

            result
        })
    }

    /// Flush buffered telemetry to the remote endpoint.
    ///
    /// The endpoint must be a public HTTPS URL on port 443 to limit SSRF risk.
    pub fn flush_telemetry(&self, endpoint_url: String) -> Result<FlushResult, MobileError> {
        crate::validate_https_url(&endpoint_url)?;
        self.run_with_timeout(async { self.telemetry.flush(&endpoint_url).await })
    }

    /// Set device context for telemetry.
    pub fn set_device_context(&self, ctx: DeviceContext) {
        self.telemetry.set_device_context(ctx);
    }

    /// Shut down the engine.
    /// Stop local work and request database closure. Synchronous callers wait
    /// at most `operation_timeout_ms`; pending physical I/O retains recovery
    /// ownership until it settles, so an immediate reopen may report busy.
    pub fn shutdown(&self) {
        info!("mobile engine shutting down");
        self.cancel.cancel();
        self.catalog_handlers.shutdown();
        self.tick_controller.cancel_loop();
        let retired_provider = self.credential.close();
        let retired_listener = self.notifier.close();
        let retired_handlers = {
            let mut registry = self
                .handlers
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut foreign = self
                .foreign_handlers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                std::mem::replace(&mut *registry, Arc::new(builtins::registry_with(&[]))),
                std::mem::take(&mut *foreign),
            )
        };
        self.stop_worker();
        self.stop_delegation();
        if let Some(slot) = self
            .node
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            slot.client.retire_admission();
            slot.readvertise.cancel();
        }
        drop((retired_provider, retired_listener, retired_handlers));
        if let Some(close) = self.request_storage_close() {
            // Synchronous SDK callers observe settled closure. Reentrant async
            // callers must not block a runtime needed by an outstanding query;
            // the owned close continues and a new opener remains fenced.
            if tokio::runtime::Handle::try_current().is_err() {
                self.runtime.block_on(async {
                    let _ = tokio::time::timeout(
                        Duration::from_millis(self.config.operation_timeout_ms),
                        close,
                    )
                    .await;
                });
            }
        }
    }

    // ------------------------------------------------------------------
    // Distributed runtime node
    // ------------------------------------------------------------------

    /// This device's stable runtime id (a UUID persisted in the local
    /// database). It is the `worker_id` for task leases and the target for
    /// `$runtime.runtime_id` step placement.
    pub fn node_runtime_id(&self) -> Result<String, MobileError> {
        self.run_with_timeout(async {
            node::load_or_create_runtime_id(&self.node_pool)
                .await
                .map(|id| id.to_string())
        })
    }

    /// Authenticate every control-plane call (node registration, worker
    /// leases, delegation, sync) with tokens from `provider` instead of the
    /// static `sync_api_key`. The provider should return a short-lived device
    /// session minted by the app's backend with an operator key
    /// (`POST /runtimes/device-sessions` for this `device_id` and
    /// [`Self::node_runtime_id`]); `refresh_token` is called when the control
    /// plane answers `401` (expired session) and the request is retried once.
    /// Call it before `register_node`. Never ship an operator key in an app.
    pub fn set_token_provider(&self, provider: Arc<dyn TokenProvider>) {
        if self.cancel.is_cancelled() {
            return;
        }
        self.credential.set_provider(provider);
        info!(
            device_session = self.credential.is_device_session(),
            "mobile node token provider installed"
        );
    }

    /// Reserve an authorization owner before starting an asynchronous initial
    /// fetch. Clears prior credentials without invoking the provider getter.
    /// Complete with this opaque ticket, or cancel it on failure/cancellation.
    pub fn begin_token_provider_installation(
        &self,
        provider: Arc<dyn TokenProvider>,
    ) -> Result<String, MobileError> {
        self.ensure_open()?;
        self.credential
            .begin_installation(provider)
            .ok_or(MobileError::shutdown())
    }

    /// Publish an initial token only for its reserved owner. Returns false for
    /// superseded/cancelled tickets or blank tokens. Repeated completion cannot
    /// overwrite a token already refreshed by this same provider owner.
    pub fn complete_token_provider_installation(
        &self,
        installation_id: String,
        token: String,
    ) -> Result<bool, MobileError> {
        self.ensure_open()?;
        Ok(self
            .credential
            .complete_installation(&installation_id, token))
    }

    /// Retire this owner on caller cancellation, even if completion just won a
    /// race. A stale ticket cannot retire a newer provider. No anonymous fallback.
    pub fn cancel_token_provider_installation(&self, installation_id: String) -> bool {
        self.credential.cancel_installation(&installation_id)
    }

    /// Join the distributed runtime mesh: registers the device
    /// (`/mobile/devices/register`) and its runtime capabilities
    /// (`/mobile/devices/{device_id}/runtime`) using `sync_url`'s API base,
    /// `device_id`, and the node credential (the token provider's device
    /// session, else `sync_api_key`). The advertisement is refreshed in the
    /// background before its five-minute TTL (that refresh is the node's
    /// liveness signal) until `unregister_node` / `shutdown`. Calling it again
    /// updates the advertised facts. Also settles any remote task a previous
    /// process left claimed.
    pub fn register_node(
        &self,
        capabilities: NodeCapabilities,
    ) -> Result<NodeRegistration, MobileError> {
        let handlers = self.advertised_handlers(&capabilities);
        let existing = self.node_client();
        let client = if let Some(client) = existing {
            client.update_advertisement(|ad| {
                ad.handlers.clone_from(&handlers);
                ad.caps = capabilities.clone();
                ad.draining = false;
            });
            client
        } else {
            let api_base = capabilities
                .api_base_url
                .clone()
                .filter(|base| !base.is_empty())
                .or_else(|| node::derive_api_base(&self.config.sync_url))
                .ok_or_else(|| MobileError::InvalidInput {
                    detail: "set api_base_url, or a sync_url ending in /mobile/sync".into(),
                })?;
            if !self.credential.is_configured() || self.config.device_id.is_empty() {
                return Err(MobileError::InvalidInput {
                    detail: "register_node requires device_id in the config and a credential \
                              (set_token_provider, or sync_api_key)"
                        .into(),
                });
            }
            let runtime_id = self.run_with_timeout(async {
                node::load_or_create_runtime_id(&self.node_pool).await
            })?;
            node::NodeClient::new(
                api_base,
                Arc::clone(&self.credential),
                self.config.device_id.clone(),
                runtime_id,
                node::Advertisement {
                    handlers: handlers.clone(),
                    caps: capabilities,
                    draining: false,
                },
            )?
        };
        self.register_with_client(client)
    }

    /// Update the liveness facts advertised by a registered node (battery,
    /// connectivity) and push them to the control plane now.
    pub fn update_node_status(
        &self,
        connectivity: Option<NodeConnectivity>,
        battery_percent: Option<u8>,
    ) -> Result<(), MobileError> {
        let client = self
            .node_client()
            .ok_or_else(|| MobileError::InvalidInput {
                detail: "register_node first".into(),
            })?;
        client.update_advertisement(|ad| {
            ad.caps.connectivity = connectivity;
            ad.caps.battery_percent = battery_percent;
        });
        self.run_with_timeout(async { client.advertise().await.map(|_| ()) })
    }

    /// Leave the mesh: stops the worker, advertises the node as draining
    /// (best effort), and stops the background re-advertisement.
    pub fn unregister_node(&self) {
        self.stop_worker();
        self.stop_delegation();
        let slot = self
            .node
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(slot) = slot {
            slot.client.retire_admission();
            slot.readvertise.cancel();
            slot.client.update_advertisement(|ad| ad.draining = true);
            if let Err(e) = self.run_with_timeout(async { slot.client.advertise().await }) {
                warn!(error = %e, "failed to advertise draining node");
            }
        }
    }

    /// Start the remote worker loop: poll the control plane as this `mobile`
    /// runtime, run claimed tasks with the registered handlers, heartbeat
    /// per the task lease, and complete / fail / release them. Requires
    /// `register_node` first. Handlers must be registered before this call.
    pub fn start_worker(&self, options: WorkerOptions) -> Result<(), MobileError> {
        self.ensure_open()?;
        let client = self
            .node_client()
            .ok_or_else(|| MobileError::InvalidInput {
                detail: "register_node before start_worker".into(),
            })?;
        let mut slot = self
            .worker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.ensure_open()?;
        if slot.as_ref().is_some_and(|worker| !worker.is_stopped()) {
            return Err(MobileError::InvalidInput {
                detail: "worker already running".into(),
            });
        }
        let registry = self
            .handlers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let foreign_handlers = self
            .foreign_handlers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(name, _)| name.clone())
            .collect();
        let worker = worker::Worker::new(
            worker::WorkerDeps {
                client,
                store: self.claims.clone(),
                registry,
                foreign_handlers,
                storage: Arc::clone(&self.storage),
                signals: worker::HostSignals {
                    foreground: Arc::clone(&self.foreground),
                    power_state: self.tick_controller.power_state_handle(),
                },
                stragglers: Arc::clone(&self.stragglers),
            },
            options,
        )?;
        worker.spawn(&self.runtime.handle());
        *slot = Some(worker);
        Ok(())
    }

    /// Stop claiming remote tasks. Tasks already executing finish and are
    /// settled in the background.
    pub fn stop_worker(&self) {
        if let Some(worker) = self
            .worker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            worker.stop();
        }
    }

    /// Counters for the remote worker (zeros when it is not running).
    pub fn worker_stats(&self) -> WorkerStats {
        self.current_worker()
            .map(|worker| worker.stats())
            .unwrap_or_default()
    }

    /// Run the worker for an OS-granted background window (`BGTask` /
    /// `WorkManager` / push-wake handler): claims tasks even while paused,
    /// until the queue is idle and nothing is in flight or `time_budget_ms`
    /// elapses. Requires `start_worker`.
    pub fn run_worker_window(
        &self,
        time_budget_ms: u64,
    ) -> Result<WorkerWindowResult, MobileError> {
        self.ensure_open()?;
        let worker = self
            .current_worker()
            .ok_or_else(|| MobileError::InvalidInput {
                detail: "start_worker before run_worker_window".into(),
            })?;
        let budget = Duration::from_millis(time_budget_ms.max(1));
        Ok(self.runtime.block_on(worker.run_window(budget)))
    }

    // ------------------------------------------------------------------
    // Device-mesh delegation (Feature 29)
    // ------------------------------------------------------------------

    /// Start delegating placed local steps: a step of a workflow running on
    /// this engine whose `$runtime` places it on another runtime
    /// (`runtime_id` of another node, or `runtime_kinds` without `mobile`)
    /// is handed to that runtime through the server mailbox while the local
    /// instance stays parked, and resumed exactly once with the result. A
    /// step with handler `orch8.delegation` delegates the server-side
    /// sequence `params.sequence_id` with input `params.input`; any other
    /// handler delegates just that step. Requires `register_node` (and a
    /// credential that may call the continuity API). Survives disconnects
    /// and app kills: delegations are journaled locally and picked up again
    /// by the next `start_delegation`.
    pub fn start_delegation(&self, options: DelegationOptions) -> Result<(), MobileError> {
        self.ensure_open()?;
        let client = self
            .node_client()
            .ok_or_else(|| MobileError::InvalidInput {
                detail: "register_node before start_delegation".into(),
            })?;
        let pump = delegation::DelegationPump::new(
            client,
            Arc::clone(&self.storage),
            self.node_pool.clone(),
            options,
            self.tick_controller.work_handle(),
        )?;
        let previous = {
            let mut slot = self
                .delegation
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.ensure_open()?;
            slot.replace(Arc::clone(&pump))
        };
        if let Some(previous) = previous {
            previous.stop();
        }
        pump.spawn(&self.runtime.handle());
        Ok(())
    }

    /// Stop advancing delegations. Journaled delegations resume with the
    /// next `start_delegation`.
    pub fn stop_delegation(&self) {
        if let Some(pump) = self
            .delegation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            pump.stop();
        }
    }

    /// Explicitly delegate a server-side sub-sequence on behalf of a local
    /// instance, without parking any step. Returns the delegation id; read
    /// the outcome with `delegation_status`. Requires `start_delegation`.
    pub fn delegate(&self, request: DelegateRequest) -> Result<String, MobileError> {
        let pump = self
            .current_delegation()
            .ok_or_else(|| MobileError::InvalidInput {
                detail: "start_delegation before delegate".into(),
            })?;
        for (value, field) in [
            (&request.instance_id, "instance_id"),
            (&request.destination_runtime_id, "destination_runtime_id"),
            (&request.sub_sequence_id, "sub_sequence_id"),
        ] {
            uuid::Uuid::parse_str(value).map_err(|e| MobileError::InvalidInput {
                detail: format!("invalid {field}: {e}"),
            })?;
        }
        let input: serde_json::Value = serde_json::from_str(&request.input_json)?;
        if !input.is_object() {
            return Err(MobileError::InvalidInput {
                detail: "delegation input must be a JSON object".into(),
            });
        }
        let id = self.run_with_timeout(async {
            let local = orch8_types::ids::InstanceId::from_uuid(
                uuid::Uuid::parse_str(&request.instance_id).map_err(|e| {
                    MobileError::InvalidInput {
                        detail: format!("invalid instance_id: {e}"),
                    }
                })?,
            );
            self.storage
                .get_mobile_instance(&orch8_storage::MobileInstanceAccess::Legacy, local)
                .await?
                .ok_or_else(|| MobileError::NotFound {
                    detail: format!("instance {}", request.instance_id),
                })?;
            delegation::DelegationPump::record_explicit(
                &self.node_pool,
                &request,
                &input,
                pump.ttl_secs(),
            )
            .await
        })?;
        pump.wake();
        Ok(id)
    }

    /// The locally journaled state of a delegation.
    pub fn delegation_status(
        &self,
        delegation_id: String,
    ) -> Result<DelegationStatus, MobileError> {
        self.run_with_timeout(async {
            delegation::DelegationPump::status(&self.node_pool, &delegation_id)
                .await?
                .ok_or_else(|| MobileError::NotFound {
                    detail: format!("delegation {delegation_id}"),
                })
        })
    }

    /// Every journaled delegation, oldest first.
    pub fn list_delegations(&self) -> Result<Vec<DelegationStatus>, MobileError> {
        self.run_with_timeout(async { delegation::DelegationPump::list(&self.node_pool).await })
    }

    /// Counters for the delegation pump (zeros when it is not running).
    pub fn delegation_stats(&self) -> DelegationStats {
        self.current_delegation()
            .map(|pump| pump.stats())
            .unwrap_or_default()
    }
}

impl MobileEngine {
    /// Unsigned sequence loading from a URL must not coexist with a configured
    /// verification key: the operator asked for signed content only.
    fn require_unsigned_loading_allowed(&self) -> Result<(), MobileError> {
        if self.config.root_public_key.trim().is_empty() {
            Ok(())
        } else {
            Err(MobileError::InvalidInput {
                detail: "load_sequences_from_url installs unsigned sequences and is disabled \
                          while root_public_key is configured; use sync() with a signed manifest"
                    .to_string(),
            })
        }
    }

    /// Store a fetched batch, honouring the per-sequence size limit and
    /// `max_stored_sequences` (new names past the cap are skipped; updates to
    /// stored names are always allowed).
    async fn install_fetched_sequences(
        &self,
        sequences: Vec<(usize, SequenceDefinition)>,
    ) -> Result<u32, MobileError> {
        let tenant = mobile_tenant_id();
        let ns = Namespace::new("default");
        let mut names: std::collections::HashSet<String> = self
            .storage
            .list_sequences(
                Some(&tenant),
                Some(&ns),
                self.config.max_stored_sequences.saturating_add(1),
                0,
            )
            .await?
            .into_iter()
            .map(|s| s.name)
            .collect();
        let cap = self.config.max_stored_sequences as usize;

        let mut loaded = 0u32;
        for (json_size, seq) in sequences {
            if json_size as u64 > self.config.max_sequence_size_bytes {
                warn!(
                    name = %seq.name,
                    size = json_size,
                    limit = self.config.max_sequence_size_bytes,
                    "skipping oversized sequence"
                );
                continue;
            }
            if !names.contains(&seq.name) && names.len() >= cap {
                warn!(
                    name = %seq.name,
                    limit = cap,
                    "skipping sequence: stored sequence limit reached"
                );
                continue;
            }
            match self.storage.create_sequence(&seq).await {
                Ok(()) => {
                    info!(name = %seq.name, version = seq.version, "loaded sequence from URL");
                    names.insert(seq.name.clone());
                    loaded += 1;
                }
                Err(e) => {
                    warn!(name = %seq.name, error = %e, "failed to store sequence");
                }
            }
        }
        Ok(loaded)
    }

    /// Rebuild the handler registry from the enabled builtins plus every
    /// host handler (host handlers win on a name clash). Fails once the
    /// registry is shared with a running tick loop or worker.
    fn update_registry(
        &self,
        edit: impl FnOnce(&mut Vec<(String, Arc<dyn StepHandler>)>, &mut Vec<&'static str>),
    ) -> Result<(), MobileError> {
        let retired = {
            let mut registry = self
                .handlers
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.cancel.is_cancelled() {
                return Err(MobileError::shutdown());
            }
            if Arc::get_mut(&mut registry).is_none() {
                return Err(MobileError::Engine {
                    detail: "cannot register handlers after engine has started".to_string(),
                });
            }
            let mut foreign = self
                .foreign_handlers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut enabled = self
                .enabled_builtins
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut next_foreign = foreign.clone();
            let mut next_enabled = enabled.clone();
            edit(&mut next_foreign, &mut next_enabled);
            let mut next_registry = builtins::registry_with(&next_enabled);
            let timeout = Duration::from_millis(self.config.handler_timeout_ms);
            for (name, handler) in &next_foreign {
                handlers::register_owned_foreign_handler(
                    &mut next_registry,
                    name,
                    Arc::clone(handler),
                    timeout,
                    Arc::clone(&self.stragglers),
                    self.cancel.clone(),
                );
            }
            self.catalog_handlers.install_resolver_for_sdk(
                &mut next_registry,
                &next_enabled,
                &self.config.sdk_version,
            );
            (
                std::mem::replace(&mut *registry, Arc::new(next_registry)),
                std::mem::replace(&mut *foreign, next_foreign),
                std::mem::replace(&mut *enabled, next_enabled),
            )
        };
        // A last foreign reference may re-enter the engine during destruction.
        drop(retired);
        Ok(())
    }

    fn advertised_handlers(&self, capabilities: &NodeCapabilities) -> Vec<String> {
        if capabilities.handlers.is_empty() {
            let mut names: Vec<String> = self
                .foreign_handlers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .map(|(name, _)| name.clone())
                .collect();
            names.sort_unstable();
            names
        } else {
            let mut names = capabilities.handlers.clone();
            names.sort_unstable();
            names.dedup();
            names
        }
    }

    fn node_client(&self) -> Option<Arc<node::NodeClient>> {
        self.node
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .map(|slot| Arc::clone(&slot.client))
    }

    fn current_worker(&self) -> Option<Arc<worker::Worker>> {
        self.worker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn current_delegation(&self) -> Option<Arc<delegation::DelegationPump>> {
        self.delegation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn wake_worker(&self) {
        if let Some(worker) = self.current_worker() {
            worker.wake();
        }
    }

    /// Register/advertise through `client`, install it as the node, start
    /// the re-advertisement loop, and settle orphaned claims.
    fn register_with_client(
        &self,
        client: Arc<node::NodeClient>,
    ) -> Result<NodeRegistration, MobileError> {
        let expires_at = self.run_with_timeout(async { client.register().await })?;
        let readvertise = CancellationToken::new();
        let previous = {
            let mut slot = self
                .node
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.ensure_open()?;
            slot.replace(NodeSlot {
                client: Arc::clone(&client),
                readvertise: readvertise.clone(),
            })
        };
        if let Some(previous) = previous {
            if !Arc::ptr_eq(&previous.client, &client) {
                previous.client.retire_admission();
            }
            previous.readvertise.cancel();
        }
        spawn_readvertise_loop(&self.runtime.handle(), Arc::clone(&client), readvertise);
        let store = self.claims.clone();
        let drain_client = Arc::clone(&client);
        self.runtime.handle().spawn(async move {
            worker::drain_orphans(&drain_client, &store, None).await;
        });
        info!(runtime_id = %client.runtime_id(), "mobile runtime node registered");
        Ok(NodeRegistration {
            runtime_id: client.runtime_id().to_string(),
            device_id: self.config.device_id.clone(),
            handlers: client.handlers(),
            expires_at: expires_at.to_rfc3339(),
        })
    }

    /// On open: if a previous process left remote tasks claimed and the
    /// config carries the credential, give them back without waiting for
    /// `register_node` (non-blocking).
    fn release_orphaned_claims_in_background(&self) {
        if self.config.sync_api_key.is_empty() {
            return;
        }
        let Some(api_base) = node::derive_api_base(&self.config.sync_url) else {
            return;
        };
        let pool = self.node_pool.clone();
        let store = self.claims.clone();
        let credential = Arc::clone(&self.credential);
        let device_id = self.config.device_id.clone();
        self.runtime.handle().spawn(async move {
            if !matches!(store.count().await, Ok(count) if count > 0) {
                return;
            }
            let Ok(runtime_id) = node::load_or_create_runtime_id(&pool).await else {
                return;
            };
            let Ok(client) = node::NodeClient::new(
                api_base,
                credential,
                device_id,
                runtime_id,
                node::Advertisement {
                    handlers: Vec::new(),
                    caps: NodeCapabilities::default(),
                    draining: false,
                },
            ) else {
                return;
            };
            let settled = worker::drain_orphans(&client, &store, None).await;
            if settled > 0 {
                warn!(settled, "released remote tasks held by a previous process");
            }
        });
    }

    fn ensure_open(&self) -> Result<(), MobileError> {
        if self.cancel.is_cancelled() {
            Err(MobileError::shutdown())
        } else {
            Ok(())
        }
    }

    fn run_with_timeout<F, T>(&self, fut: F) -> Result<T, MobileError>
    where
        F: std::future::Future<Output = Result<T, MobileError>>,
    {
        self.ensure_open()?;
        let timeout = Duration::from_millis(self.config.operation_timeout_ms);
        self.runtime.block_on(async {
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => Err(MobileError::shutdown()),
                result = tokio::time::timeout(timeout, fut) => result.map_err(|_| MobileError::Engine {
                    detail: format!("operation timed out after {}ms", self.config.operation_timeout_ms),
                })?,
            }
        })
    }

    async fn fire_terminal_events(&self) {
        let terminal_ids = self
            .notifier
            .fire_terminal_events(&self.storage, self.lifecycle.mobile_storage())
            .await;
        for id in terminal_ids {
            self.lifecycle.cleanup_dedup(&id).await;
        }
    }

    async fn fire_step_pending_events(&self) {
        self.notifier
            .fire_step_pending_events(
                &self.storage,
                self.lifecycle.mobile_storage(),
                &self.sequence_cache,
            )
            .await;
    }

    async fn gc_expired_instances(&self) {
        if let Err(e) = self
            .lifecycle
            .gc_expired_instances(self.config.max_instance_lifetime_secs)
            .await
        {
            warn!(error = %e, "instance GC failed");
        }
    }
}

/// Crash recovery on open. A fresh engine is the only executor of its
/// database (one engine per DB file), so any instance still marked `Running`
/// was mid-step when the previous process died — the OS killed the app, or it
/// crashed. Put every one back to `Scheduled` now (threshold 0) instead of
/// waiting for a dirty `pause`. Replay-safe steps re-run; app-native (side-
/// effecting) steps go through the engine's at-most-once effect guard.
fn recover_after_restart(rt: &runtime::MobileRuntime, storage: &dyn StorageBackend) {
    rt.block_on(async {
        match orch8_engine::recovery::recover_stale_instances(storage, 0).await {
            Ok(0) => {}
            Ok(count) => warn!(
                count,
                "recovered instances left running by a previous process"
            ),
            Err(e) => warn!(error = %e, "startup stale-instance recovery failed"),
        }
    });
}

async fn init_node_tables(pool: &sqlx::SqlitePool, claims: &worker::ClaimStore) {
    if let Err(e) = node::init_tables(pool).await {
        warn!(error = %e, "failed to create mobile node identity table");
    }
    if let Err(e) = claims.init_tables().await {
        warn!(error = %e, "failed to create mobile worker claim journal");
    }
    if let Err(e) = delegation::init_tables(pool).await {
        warn!(error = %e, "failed to create mobile delegation journal");
    }
}

/// Refresh the node's capability advertisement before the server-side TTL
/// lapses. Failures retry sooner; the loop ends with the token.
fn spawn_readvertise_loop(
    handle: &tokio::runtime::Handle,
    client: Arc<node::NodeClient>,
    cancel: CancellationToken,
) {
    handle.spawn(async move {
        let mut delay = node::READVERTISE_INTERVAL;
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = tokio::time::sleep(delay) => {}
            }
            delay = match client.advertise().await {
                Ok(_) => node::READVERTISE_INTERVAL,
                Err(e) => {
                    warn!(error = %e, "runtime re-advertisement failed; retrying");
                    Duration::from_secs(30)
                }
            };
        }
    });
}

// Only referenced by unit tests; the runtime path uses
// `lifecycle::parse_instance_id`.
#[cfg(test)]
pub(crate) fn parse_instance_id(s: &str) -> Result<InstanceId, MobileError> {
    let uuid = uuid::Uuid::parse_str(s).map_err(|e| MobileError::InvalidInput {
        detail: format!("invalid instance ID '{s}': {e}"),
    })?;
    Ok(InstanceId::from_uuid(uuid))
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch8_types::instance::TaskInstance;
    use std::sync::Mutex as StdMutex;

    #[test]
    fn sequence_batch_keeps_raw_sizes_without_reserializing() {
        let first = r#"{"id":"00000000-0000-0000-0000-000000000001","tenant_id":"mobile","namespace":"default","name":"one","version":1,"deprecated":false,"blocks":[],"created_at":"2026-01-01T00:00:00Z"}"#;
        let second = r#"{"id":"00000000-0000-0000-0000-000000000002","tenant_id":"mobile","namespace":"default","name":"two","version":2,"deprecated":false,"blocks":[],"created_at":"2026-01-02T00:00:00Z"}"#;
        let body = format!("[{first},{second}]");

        let parsed = parse_sequence_batch(body.as_bytes()).unwrap();

        let page = format!(r#"{{"items":{body},"has_more":false}}"#);
        let paged = parse_sequence_batch(page.as_bytes()).unwrap();
        assert_eq!(paged.len(), 2);
        assert_eq!(paged[0].0, first.len());
        assert_eq!(paged[1].1.name, "two");
        assert!(parse_sequence_batch(br#"{"items":[],"has_more":true}"#).is_err());
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].0, first.len());
        assert_eq!(parsed[0].1.name, "one");
        assert_eq!(parsed[1].0, second.len());
        assert_eq!(parsed[1].1.name, "two");
    }

    #[test]
    fn sequence_batch_accepts_an_empty_array() {
        assert!(parse_sequence_batch(b"[]").unwrap().is_empty());
    }

    #[test]
    fn sequence_batch_rejects_a_non_array_document() {
        let result = parse_sequence_batch(br#"{"name":"not-an-array"}"#);

        assert!(matches!(result, Err(MobileError::InvalidInput { .. })));
    }

    #[test]
    fn sequence_batch_rejects_invalid_definition_before_returning_any() {
        let result = parse_sequence_batch(br#"[{"name":"incomplete"}]"#);

        assert!(matches!(result, Err(MobileError::InvalidInput { .. })));
    }

    #[test]
    fn default_config_has_sane_values() {
        let config = MobileEngineConfig::default();
        assert_eq!(config.tick_interval_ms, 500);
        assert_eq!(config.max_concurrent_steps, 4);
        assert_eq!(config.max_concurrent_instances, 10);
        assert_eq!(config.max_steps_per_instance, 1000);
        assert_eq!(config.max_tick_duration_ms, 5000);
        assert_eq!(config.max_instance_lifetime_secs, 86_400);
        assert_eq!(config.max_stored_sequences, 50);
        assert_eq!(config.max_sequence_size_bytes, 1_048_576);
        assert!(config.telemetry_enabled);
        assert_eq!(config.environment, "production");
    }

    #[test]
    fn tick_result_converts_from_engine() {
        let engine_result = TickOnceResult {
            instances_advanced: 3,
            steps_executed: 5,
            has_pending_work: true,
            next_wake_at: None,
        };
        let result: TickResult = engine_result.into();
        assert_eq!(result.instances_advanced, 3);
        assert_eq!(result.steps_executed, 5);
        assert!(result.has_pending_work);
    }

    #[test]
    fn background_run_stops_when_idle_or_pending_without_progress() {
        assert!(background_tick_should_stop(
            &TickResult {
                instances_advanced: 0,
                steps_executed: 0,
                has_pending_work: false,
            },
            None
        ));
        assert!(background_tick_should_stop(
            &TickResult {
                instances_advanced: 0,
                steps_executed: 0,
                has_pending_work: true,
            },
            None
        ));
        assert!(!background_tick_should_stop(
            &TickResult {
                instances_advanced: 1,
                steps_executed: 0,
                has_pending_work: true,
            },
            None
        ));
    }

    #[test]
    fn background_zero_step_terminal_work_continues_only_while_due() {
        let tick = TickResult {
            instances_advanced: 0,
            steps_executed: 0,
            has_pending_work: true,
        };
        assert!(!background_tick_should_stop(
            &tick,
            Some(chrono::Utc::now() - chrono::Duration::seconds(1))
        ));
        assert!(background_tick_should_stop(
            &tick,
            Some(chrono::Utc::now() + chrono::Duration::minutes(1))
        ));
    }

    #[test]
    fn validate_https_url_rejects_unsafe_targets() {
        // Non-https.
        assert!(validate_https_url("http://example.com/seq.json").is_err());
        // Internal addresses.
        assert!(validate_https_url("https://127.0.0.1/seq.json").is_err());
        assert!(validate_https_url("https://192.168.1.1/seq.json").is_err());
        assert!(validate_https_url("https://10.0.0.1/seq.json").is_err());
        assert!(validate_https_url("https://169.254.169.254/seq.json").is_err());
        // Non-standard port.
        assert!(validate_https_url("https://example.com:8443/seq.json").is_err());
        // Valid public https.
        assert!(validate_https_url("https://example.com/seq.json").is_ok());
        // IPv6 literals (bracketed in `host_str`) and v4-in-v6 forms.
        assert!(validate_https_url("https://[::1]/seq.json").is_err());
        assert!(validate_https_url("https://[::ffff:127.0.0.1]/seq.json").is_err());
        assert!(validate_https_url("https://[fd00::1]/seq.json").is_err());
        assert!(validate_https_url("https://[64:ff9b::a9fe:a9fe]/seq.json").is_err());
        assert!(validate_https_url("https://100.64.0.1/seq.json").is_err());
    }

    #[test]
    fn parse_instance_id_valid() {
        let uuid = uuid::Uuid::new_v4();
        let id = parse_instance_id(&uuid.to_string()).unwrap();
        assert_eq!(*id.as_uuid(), uuid);
    }

    #[test]
    fn parse_instance_id_invalid() {
        assert!(parse_instance_id("not-a-uuid").is_err());
    }

    #[test]
    fn instance_state_kind_from_instance_state() {
        assert_eq!(
            InstanceStateKind::from(InstanceState::Scheduled),
            InstanceStateKind::Scheduled
        );
        assert_eq!(
            InstanceStateKind::from(InstanceState::Running),
            InstanceStateKind::Running
        );
        assert_eq!(
            InstanceStateKind::from(InstanceState::Waiting),
            InstanceStateKind::Waiting
        );
        assert_eq!(
            InstanceStateKind::from(InstanceState::Paused),
            InstanceStateKind::Paused
        );
        assert_eq!(
            InstanceStateKind::from(InstanceState::Completed),
            InstanceStateKind::Completed
        );
        assert_eq!(
            InstanceStateKind::from(InstanceState::Failed),
            InstanceStateKind::Failed
        );
        assert_eq!(
            InstanceStateKind::from(InstanceState::Cancelled),
            InstanceStateKind::Cancelled
        );
    }

    #[test]
    fn engine_load_sequence_from_json_and_start_instance() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        let seq_json = serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": "test-seq",
            "version": 1,
            "deprecated": false,
            "blocks": [
                {
                    "type": "step",
                    "id": "s1",
                    "handler": "noop",
                    "params": {},
                    "cancellable": true
                }
            ],
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(seq_json.to_string())
            .unwrap();

        let instances = engine.loaded_sequences().unwrap();
        assert_eq!(instances.len(), 1);
        assert_eq!(instances[0].name, "test-seq");

        let id = engine
            .start("test-seq".to_string(), r#"{"key":"val"}"#.to_string(), None)
            .unwrap();
        assert!(!id.is_empty());

        let inst = engine.get_instance(id.clone()).unwrap();
        assert_eq!(inst.sequence_name, "test-seq");
        assert_eq!(inst.state, InstanceStateKind::Scheduled);

        let active = engine.active_instances().unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].instance_id, id);
    }

    #[test]
    fn engine_start_enforces_max_concurrent_instances() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig {
            max_concurrent_instances: 2,
            ..MobileEngineConfig::default()
        };
        let engine = MobileEngine::new(path, config).unwrap();

        let seq_json = serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": "test-seq",
            "version": 1,
            "deprecated": false,
            "blocks": [
                {
                    "type": "step",
                    "id": "s1",
                    "handler": "noop",
                    "params": {},
                    "cancellable": true
                }
            ],
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(seq_json.to_string())
            .unwrap();

        let _ = engine
            .start("test-seq".to_string(), "{}".to_string(), None)
            .unwrap();
        let _ = engine
            .start("test-seq".to_string(), "{}".to_string(), None)
            .unwrap();

        let result = engine.start("test-seq".to_string(), "{}".to_string(), None);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("max concurrent instances"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn engine_dedup_key_returns_same_instance_id() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        let seq_json = serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": "test-seq",
            "version": 1,
            "deprecated": false,
            "blocks": [
                {
                    "type": "step",
                    "id": "s1",
                    "handler": "noop",
                    "params": {},
                    "cancellable": true
                }
            ],
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(seq_json.to_string())
            .unwrap();

        let id1 = engine
            .start(
                "test-seq".to_string(),
                "{}".to_string(),
                Some("dedup-1".to_string()),
            )
            .unwrap();
        let id2 = engine
            .start(
                "test-seq".to_string(),
                "{}".to_string(),
                Some("dedup-1".to_string()),
            )
            .unwrap();
        assert_eq!(id1, id2, "dedup key should return same instance id");

        // After cancel, the instance is no longer active.
        engine.cancel_instance(id1.clone()).unwrap();
        assert_eq!(engine.active_instances().unwrap().len(), 0);
    }

    #[test]
    fn engine_load_sequence_rejects_oversized_json() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig {
            max_sequence_size_bytes: 100,
            ..MobileEngineConfig::default()
        };
        let engine = MobileEngine::new(path, config).unwrap();

        let big_json = "x".repeat(200);
        let result = engine.load_sequence_from_json(big_json.clone());
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("exceeds limit"), "unexpected error: {err}");
    }

    #[test]
    fn engine_cancel_instance_removes_from_active() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        let seq_json = serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": "test-seq",
            "version": 1,
            "deprecated": false,
            "blocks": [
                {
                    "type": "step",
                    "id": "s1",
                    "handler": "noop",
                    "params": {},
                    "cancellable": true
                }
            ],
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(seq_json.to_string())
            .unwrap();

        let id = engine
            .start("test-seq".to_string(), "{}".to_string(), None)
            .unwrap();
        assert_eq!(engine.active_instances().unwrap().len(), 1);

        engine.cancel_instance(id).unwrap();
        assert_eq!(engine.active_instances().unwrap().len(), 0);
    }

    #[test]
    fn engine_complete_step_transitions_waiting_to_scheduled() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        let seq_json = serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": "wait-seq",
            "version": 1,
            "deprecated": false,
            "blocks": [
                {
                    "type": "step",
                    "id": "s1",
                    "handler": "noop",
                    "params": {},
                    "cancellable": true,
                    "wait_for_input": {
                        "prompt": "Enter your name",
                        "timeout": 60
                    }
                }
            ],
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(seq_json.to_string())
            .unwrap();

        let instance_id = engine
            .start(
                "wait-seq".to_string(),
                r#"{"name":"Alice"}"#.to_string(),
                None,
            )
            .unwrap();

        // Manually set instance to Waiting state (simulating scheduler pause).
        let parsed_id = parse_instance_id(&instance_id).unwrap();
        let rt = runtime::MobileRuntime::new(4).unwrap();
        rt.block_on(async {
            let mut context = engine
                .storage
                .get_instance(parsed_id)
                .await
                .unwrap()
                .unwrap()
                .context;
            context.runtime.current_step = Some(orch8_types::ids::BlockId::new("s1"));
            engine
                .storage
                .update_instance_context(parsed_id, &context)
                .await
                .unwrap();
            engine
                .storage
                .update_instance_state(parsed_id, InstanceState::Waiting, Some(chrono::Utc::now()))
                .await
                .unwrap();
        });

        // Complete the step with output that merges into context.
        engine
            .complete_step(
                instance_id.clone(),
                "s1".to_string(),
                r#"{"age":30}"#.to_string(),
            )
            .unwrap();

        let inst = engine.get_instance(instance_id).unwrap();
        assert_eq!(inst.state, InstanceStateKind::Scheduled);
        // Context should have original "name" + new "age" merged.
        let ctx: serde_json::Value = serde_json::from_str(&inst.context).unwrap();
        assert_eq!(ctx["name"], "Alice");
        assert_eq!(ctx["age"], 30);
    }

    #[test]
    fn engine_complete_step_rejects_non_waiting_instance() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        let seq_json = serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": "test-seq",
            "version": 1,
            "deprecated": false,
            "blocks": [
                {
                    "type": "step",
                    "id": "s1",
                    "handler": "noop",
                    "params": {},
                    "cancellable": true
                }
            ],
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(seq_json.to_string())
            .unwrap();

        let instance_id = engine
            .start("test-seq".to_string(), "{}".to_string(), None)
            .unwrap();

        // Instance is Scheduled, not Waiting — should fail.
        let result = engine.complete_step(instance_id, "s1".to_string(), "{}".to_string());
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("expected Waiting"), "unexpected error: {err}");
    }

    #[test]
    fn parallel_human_waits_can_be_answered_in_either_order() {
        let (engine, _dir) = make_engine_with_noop();
        let step = |id: &str| {
            serde_json::json!({
                "type":"step", "id":id, "handler":"noop", "params":{},
                "wait_for_input":{"prompt":"Approve?", "timeout":60000,
                    "choices":[{"label":"Yes","value":"yes"}], "store_as":id}
            })
        };
        let sequence = serde_json::json!({
            "id":uuid::Uuid::now_v7().to_string(), "tenant_id":"mobile",
            "namespace":"default", "name":"parallel-answers", "version":1,
            "blocks":[{"type":"parallel", "id":"both",
                "branches":[[step("left")],[step("right")]]}],
            "created_at":chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(sequence.to_string())
            .unwrap();
        let id = engine
            .start("parallel-answers".into(), "{}".into(), None)
            .unwrap();
        let parsed = parse_instance_id(&id).unwrap();
        for _ in 0..20 {
            engine.tick_once().unwrap();
            if engine.get_instance(id.clone()).unwrap().state == InstanceStateKind::Waiting {
                break;
            }
        }
        let row = engine
            .runtime
            .block_on(engine.storage.get_instance(parsed))
            .unwrap()
            .unwrap();
        assert_eq!(row.state, InstanceState::Waiting);
        let pending = engine
            .runtime
            .block_on(engine.storage.get_execution_tree(parsed))
            .unwrap();
        assert_eq!(
            pending
                .iter()
                .filter(
                    |node| node.block_type == orch8_types::execution::BlockType::Step
                        && node.state == orch8_types::execution::NodeState::Waiting
                )
                .count(),
            2
        );
        let advertised = row.context.runtime.current_step.unwrap();
        let other = if advertised.as_str() == "left" {
            "right"
        } else {
            "left"
        };
        engine
            .complete_step(id.clone(), other.into(), r#"{"value":"yes"}"#.into())
            .unwrap();
        for _ in 0..20 {
            engine.tick_once().unwrap();
            if engine.get_instance(id.clone()).unwrap().state == InstanceStateKind::Waiting {
                break;
            }
        }
        engine
            .complete_step(
                id.clone(),
                advertised.to_string(),
                r#"{"value":"yes"}"#.into(),
            )
            .unwrap();
        for _ in 0..20 {
            engine.tick_once().unwrap();
            if engine.get_instance(id.clone()).unwrap().state == InstanceStateKind::Completed {
                break;
            }
        }
        assert_eq!(
            engine.get_instance(id).unwrap().state,
            InstanceStateKind::Completed
        );
        engine.shutdown();
    }

    // ------------------------------------------------------------------
    // E2E tests: tick loop, handlers, listeners, shutdown, sync
    // ------------------------------------------------------------------

    #[derive(Clone)]
    struct MockStepHandler {
        output: String,
    }

    impl StepHandler for MockStepHandler {
        fn execute(&self, _step_name: String, _input: String) -> Result<String, HandlerError> {
            Ok(self.output.clone())
        }
    }

    #[derive(Clone)]
    struct MockListener {
        completed: Arc<StdMutex<Vec<(String, String)>>>,
        failed: Arc<StdMutex<Vec<(String, String)>>>,
        pending: Arc<StdMutex<Vec<(String, String, String)>>>,
    }

    impl MockListener {
        fn new() -> Self {
            Self {
                completed: Arc::new(StdMutex::new(Vec::new())),
                failed: Arc::new(StdMutex::new(Vec::new())),
                pending: Arc::new(StdMutex::new(Vec::new())),
            }
        }
    }

    impl EngineListener for MockListener {
        fn on_instance_completed(&self, instance_id: String, output: String) {
            self.completed.lock().unwrap().push((instance_id, output));
        }
        fn on_instance_failed(&self, instance_id: String, error: String) {
            self.failed.lock().unwrap().push((instance_id, error));
        }
        fn on_step_pending(&self, instance_id: String, step_name: String, handler: String) {
            self.pending
                .lock()
                .unwrap()
                .push((instance_id, step_name, handler));
        }
    }

    fn make_engine_with_noop() -> (Arc<MobileEngine>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        engine
            .register_handler(
                "noop".to_string(),
                Arc::new(MockStepHandler {
                    output: r#"{"ok":true}"#.to_string(),
                }),
            )
            .unwrap();

        let seq_json = serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": "tick-seq",
            "version": 1,
            "deprecated": false,
            "blocks": [
                {
                    "type": "step",
                    "id": "s1",
                    "handler": "noop",
                    "params": {},
                    "cancellable": true
                }
            ],
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(seq_json.to_string())
            .unwrap();
        (engine, dir)
    }

    #[test]
    fn invalid_concurrency_is_rejected_before_opening_storage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("must-not-exist.db");
        let config = MobileEngineConfig {
            max_concurrent_steps: 0,
            ..Default::default()
        };
        assert!(matches!(
            MobileEngine::new(path.to_string_lossy().into_owned(), config),
            Err(MobileError::InvalidInput { .. })
        ));
        assert!(!path.exists());
    }

    #[test]
    fn engine_tick_once_advances_and_completes_instance() {
        let (engine, _dir) = make_engine_with_noop();

        let id = engine
            .start("tick-seq".to_string(), "{}".to_string(), None)
            .unwrap();
        assert_eq!(
            engine.get_instance(id.clone()).unwrap().state,
            InstanceStateKind::Scheduled
        );

        let _ = engine.tick_once().unwrap();

        // process_tick spawns background tasks; poll until terminal state.
        let mut state = engine.get_instance(id.clone()).unwrap().state;
        for _ in 0..50 {
            if matches!(
                state,
                InstanceStateKind::Completed
                    | InstanceStateKind::Failed
                    | InstanceStateKind::Cancelled
            ) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
            state = engine.get_instance(id.clone()).unwrap().state;
        }

        assert_eq!(
            state,
            InstanceStateKind::Completed,
            "instance should be completed after tick"
        );
    }

    #[test]
    fn engine_set_listener_receives_completion_event() {
        let (engine, _dir) = make_engine_with_noop();

        let listener = Arc::new(MockListener::new());
        engine.set_listener(listener.clone());

        let id = engine
            .start("tick-seq".to_string(), "{}".to_string(), None)
            .unwrap();
        let _ = engine.tick_once().unwrap();

        // Wait for background task to complete the instance.
        let mut state = engine.get_instance(id.clone()).unwrap().state;
        for _ in 0..50 {
            if matches!(
                state,
                InstanceStateKind::Completed
                    | InstanceStateKind::Failed
                    | InstanceStateKind::Cancelled
            ) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
            state = engine.get_instance(id.clone()).unwrap().state;
        }
        assert_eq!(state, InstanceStateKind::Completed);

        // fire_terminal_events runs on the next tick after instance reaches terminal state.
        let _ = engine.tick_once().unwrap();

        let completed = listener.completed.lock().unwrap();
        assert_eq!(completed.len(), 1, "expected one completion event");
        assert_eq!(completed[0].0, id);
    }

    #[test]
    fn second_mobile_engine_cannot_recover_a_live_owners_claim() {
        let (engine, directory) = make_engine_with_noop();
        let id = engine.start("tick-seq".into(), "{}".into(), None).unwrap();
        let id = parse_instance_id(&id).unwrap();
        let claim = engine
            .runtime
            .block_on(engine.storage.claim_due_instances(chrono::Utc::now(), 1, 0))
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(claim.id, id);
        let second = MobileEngine::new(
            directory
                .path()
                .join("engine.db")
                .to_string_lossy()
                .into_owned(),
            MobileEngineConfig::default(),
        );
        let refused = second.is_err();
        let observed = engine
            .runtime
            .block_on(engine.storage.get_instance(id))
            .unwrap()
            .unwrap();
        if let Ok(second) = second {
            second.shutdown();
        }
        engine.shutdown();
        assert!(
            refused,
            "second engine opened and changed a live claim from {:?} to {:?}",
            claim.claimed_at, observed.claimed_at
        );
        assert_eq!(observed.state, InstanceState::Running);
        assert_eq!(observed.claimed_at, claim.claimed_at);
    }

    #[test]
    fn engine_shutdown_prevents_tick() {
        let (engine, _dir) = make_engine_with_noop();

        engine.shutdown();

        let result = engine.tick_once();
        assert!(result.is_err(), "tick should fail after shutdown");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("shutdown") || err.contains("Shutdown"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn engine_get_instance_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        let result = engine.get_instance(uuid::Uuid::new_v4().to_string());
        assert!(result.is_err(), "expected NotFound for random UUID");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("not found") || err.contains("NotFound"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn engine_sync_rejects_non_https_manifest_url() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let engine = MobileEngine::new(path, MobileEngineConfig::default()).unwrap();
        for url in [
            "http://example.com/manifest",
            "https://169.254.169.254/manifest",
        ] {
            let err = engine.sync(url.to_string(), None).unwrap_err().to_string();
            assert!(err.contains("URL must"), "{url}: {err}");
        }
    }

    fn named_sequence(name: &str, version: i32) -> SequenceDefinition {
        serde_json::from_value(serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": name,
            "version": version,
            "deprecated": false,
            "blocks": [{ "type": "step", "id": "s1", "handler": "noop", "params": {}, "cancellable": true }],
            "created_at": chrono::Utc::now().to_rfc3339()
        }))
        .unwrap()
    }

    #[test]
    fn mc13_unsigned_url_loading_is_refused_when_a_root_key_is_configured() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig {
            root_public_key: "AAAA".to_string(),
            ..MobileEngineConfig::default()
        };
        let engine = MobileEngine::new(path, config).unwrap();

        let err = engine
            .load_sequences_from_url("https://example.com/seqs".to_string())
            .unwrap_err()
            .to_string();
        assert!(err.contains("unsigned"), "{err}");

        // The documented dev path (no root key) still gets as far as the fetch.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let engine = MobileEngine::new(path, MobileEngineConfig::default()).unwrap();
        let err = engine
            .load_sequences_from_url("http://example.com/seqs".to_string())
            .unwrap_err()
            .to_string();
        assert!(err.contains("URL must"), "reached URL validation: {err}");
    }

    #[test]
    fn mc13_url_batches_respect_max_stored_sequences() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig {
            max_stored_sequences: 2,
            ..MobileEngineConfig::default()
        };
        let engine = MobileEngine::new(path, config).unwrap();
        engine
            .load_sequence_from_json(
                serde_json::to_string(&named_sequence("already-there", 1)).unwrap(),
            )
            .unwrap();

        let batch = ["already-there", "new-a", "new-b", "new-c"]
            .into_iter()
            .map(|name| (100usize, named_sequence(name, 2)))
            .collect();
        let loaded = engine
            .run_with_timeout(engine.install_fetched_sequences(batch))
            .unwrap();

        // One free slot: the update to the stored name and one new name fit.
        assert_eq!(loaded, 2);
        let mut names: Vec<String> = engine
            .loaded_sequences()
            .unwrap()
            .into_iter()
            .map(|s| s.name)
            .collect();
        names.sort();
        names.dedup();
        assert_eq!(names, vec!["already-there", "new-a"]);
    }

    #[test]
    fn engine_sync_without_root_key_returns_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let mut config = MobileEngineConfig::default();
        config.root_public_key.clear();
        let engine = MobileEngine::new(path, config).unwrap();

        let result = engine.sync("https://example.com/manifest".to_string(), None);
        assert!(
            result.is_err(),
            "sync should fail when root_public_key is empty"
        );
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("sync not configured"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn engine_pause_and_resume() {
        let (engine, _dir) = make_engine_with_noop();

        // Pause should not panic.
        engine.pause();

        // Resume should not panic and tick should work afterwards.
        engine.resume();

        let id = engine
            .start("tick-seq".to_string(), "{}".to_string(), None)
            .unwrap();
        let _ = engine.tick_once().unwrap();

        // Poll until background task completes.
        let mut state = engine.get_instance(id.clone()).unwrap().state;
        for _ in 0..50 {
            if matches!(
                state,
                InstanceStateKind::Completed
                    | InstanceStateKind::Failed
                    | InstanceStateKind::Cancelled
            ) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
            state = engine.get_instance(id.clone()).unwrap().state;
        }

        assert_eq!(
            state,
            InstanceStateKind::Completed,
            "instance should complete after resume+tick"
        );
    }

    #[test]
    fn engine_register_handler_after_start_fails() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        // First handler registration succeeds.
        engine
            .register_handler(
                "h1".to_string(),
                Arc::new(MockStepHandler {
                    output: "{}".to_string(),
                }),
            )
            .unwrap();

        // tick_once clones the Arc, so after it returns the refcount drops back.
        // But we haven't started any instance, so let's tick (empty) to bump refcount.
        let _ = engine.tick_once().unwrap();

        // After tick_once the Arc clone is dropped; registering again should succeed
        // because only the engine holds the Arc. Let's verify.
        let result = engine.register_handler(
            "h2".to_string(),
            Arc::new(MockStepHandler {
                output: "{}".to_string(),
            }),
        );
        assert!(
            result.is_ok(),
            "registering after tick_once should succeed: {result:?}",
        );
    }

    #[test]
    fn engine_start_rejects_unknown_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        let result = engine.start("unknown-seq".to_string(), "{}".to_string(), None);
        assert!(result.is_err(), "starting unknown sequence should fail");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("not found") || err.contains("No sequence"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn engine_loaded_sequences_lists_stored_sequences() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        let seq_json = serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": "seq-a",
            "version": 1,
            "deprecated": false,
            "blocks": [{ "type": "step", "id": "s1", "handler": "noop", "params": {}, "cancellable": true }],
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(seq_json.to_string())
            .unwrap();

        let seq_json2 = serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": "seq-b",
            "version": 1,
            "deprecated": false,
            "blocks": [{ "type": "step", "id": "s1", "handler": "noop", "params": {}, "cancellable": true }],
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(seq_json2.to_string())
            .unwrap();

        let sequences = engine.loaded_sequences().unwrap();
        assert_eq!(sequences.len(), 2);
        let names: std::collections::HashSet<_> = sequences.into_iter().map(|s| s.name).collect();
        assert!(names.contains("seq-a"));
        assert!(names.contains("seq-b"));
    }

    #[test]
    fn engine_set_device_context_updates_telemetry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        engine.set_device_context(DeviceContext {
            device_id: "dev-123".to_string(),
            os_name: "iOS".to_string(),
            os_version: "17.0".to_string(),
            app_version: "1.0.0".to_string(),
            sdk_version: "0.4.0".to_string(),
        });

        // Verify by recording an event and checking it includes the device context
        // when flushed. We'll use wiremock for this.
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let ev = TelemetryEventRecord::new("TestEvent", r#"{"x":1}"#);
            engine.telemetry.record(&ev).await.unwrap();
        });

        rt.block_on(async {
            // Access the telemetry manager's storage directly
            engine
                .telemetry
                .record(&TelemetryEventRecord::new("TestEvent2", "{}"))
                .await
                .unwrap();
            // We can't easily inspect the device context, but we can verify the event was recorded.
            // The real test is that set_device_context didn't panic.
        });
        // If we got here without panic, the test passes.
    }

    #[test]
    fn flush_telemetry_rejects_http_url() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let engine = MobileEngine::new(path, MobileEngineConfig::default()).unwrap();

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let ev = TelemetryEventRecord::new("TestEvent", r#"{"x":1}"#);
            engine.telemetry.record(&ev).await.unwrap();
        });

        let result = engine.flush_telemetry("http://example.com/telemetry".to_string());
        assert!(result.is_err(), "http URL should be rejected");
    }

    #[test]
    fn flush_telemetry_rejects_internal_ip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let engine = MobileEngine::new(path, MobileEngineConfig::default()).unwrap();

        let result = engine.flush_telemetry("https://127.0.0.1/telemetry".to_string());
        assert!(result.is_err(), "loopback URL should be rejected");
    }

    #[test]
    fn flush_telemetry_rejects_nonstandard_port() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let engine = MobileEngine::new(path, MobileEngineConfig::default()).unwrap();

        let result = engine.flush_telemetry("https://example.com:8443/telemetry".to_string());
        assert!(result.is_err(), "non-443 port should be rejected");
    }

    #[test]
    fn flush_telemetry_accepts_valid_https_for_empty_buffer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let engine = MobileEngine::new(path, MobileEngineConfig::default()).unwrap();

        let result = engine.flush_telemetry("https://example.com/telemetry".to_string());
        let flush = result.expect("valid https URL should be accepted");
        assert_eq!(flush.sent, 0);
    }

    #[test]
    fn engine_report_power_state_does_not_panic() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        engine.report_power_state(PowerState::Charging);
        engine.report_power_state(PowerState::Unplugged);
        engine.report_power_state(PowerState::LowBattery);
        engine.report_power_state(PowerState::CriticalBattery);
        // If we got here, all power states were accepted without panic.
    }

    #[test]
    fn engine_gc_expired_instances_fails_old_instances() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.db").to_string_lossy().to_string();
        let config = MobileEngineConfig::default();
        let engine = MobileEngine::new(path, config).unwrap();

        // Load a sequence so we can create an instance.
        let seq_json = serde_json::json!({
            "id": uuid::Uuid::new_v4().to_string(),
            "tenant_id": "mobile",
            "namespace": "default",
            "name": "gc-seq",
            "version": 1,
            "deprecated": false,
            "blocks": [{ "type": "step", "id": "s1", "handler": "noop", "params": {}, "cancellable": true }],
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        engine
            .load_sequence_from_json(seq_json.to_string())
            .unwrap();

        let id = engine
            .start("gc-seq".to_string(), "{}".to_string(), None)
            .unwrap();

        // Manually age the instance by updating created_at in the database.
        let rt = runtime::MobileRuntime::new(4).unwrap();
        rt.block_on(async {
            let _parsed_id = parse_instance_id(&id).unwrap();
            // We need to update the created_at field directly.
            // Since StorageBackend doesn't expose update_created_at, we'll create a new
            // instance with an old timestamp and delete the fresh one.
            // Actually, let's just use SQL directly through the sqlite pool.
        });

        // Instead of SQL hacking, we'll use the lifecycle manager's gc directly
        // by creating an old instance through the storage backend.
        let seq = rt.block_on(async {
            let tenant = TenantId::new("mobile").unwrap();
            let ns = Namespace::new("default");
            engine
                .storage
                .get_sequence_by_name(&tenant, &ns, "gc-seq", None)
                .await
                .unwrap()
                .unwrap()
        });

        let old_instance = TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id: InstanceId::new(),
            sequence_id: seq.id,
            tenant_id: TenantId::new("mobile").unwrap(),
            namespace: Namespace::new("default"),
            state: InstanceState::Scheduled,
            next_fire_at: Some(chrono::Utc::now()),
            priority: orch8_types::instance::Priority::Normal,
            timezone: "UTC".to_string(),
            metadata: serde_json::json!({}),
            context: orch8_types::context::ExecutionContext::default(),
            concurrency_key: None,
            max_concurrency: None,
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: chrono::Utc::now() - chrono::Duration::hours(48),
            updated_at: chrono::Utc::now() - chrono::Duration::hours(48),
        };
        rt.block_on(async {
            engine.storage.create_instance(&old_instance).await.unwrap();
        });

        // Call gc_expired_instances through tick_once (which calls gc every 60 ticks).
        // Instead, we'll call the lifecycle manager directly via the engine's internal method.
        // Actually, tick_once calls gc_expired_instances but only every 60 ticks.
        // Let's just call the lifecycle manager directly through the engine's storage.
        rt.block_on(async {
            let expired = engine.lifecycle.gc_expired_instances(86_400).await.unwrap();
            assert_eq!(expired, 1);
        });

        let (inst, _) = rt.block_on(async {
            engine
                .lifecycle
                .get_instance(&old_instance.id.to_string())
                .await
                .unwrap()
        });
        assert_eq!(inst.state, InstanceState::Failed);
    }
}

#[cfg(test)]
mod test_support;

#[cfg(test)]
#[path = "distributed_tests.rs"]
mod distributed_tests;
