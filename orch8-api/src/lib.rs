#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
pub mod alerts;
pub mod api_keys;
pub mod approval_actions;
pub mod approvals;
pub mod auth;
pub mod browser_sessions;
pub(crate) mod budgets;
pub mod changes;
pub mod circuit_breakers;
pub mod client_contract;
pub mod cluster;
pub mod continuity;
pub mod credentials;
pub mod cron;
pub mod dataflow;
pub mod device_sessions;
pub mod diagnosis;
pub mod dlq_groups;
pub mod embed;
pub mod entitlements;
pub mod error;
pub mod events;
pub mod federation;
pub mod health;
pub mod input_schema;
pub mod inspect;
pub mod instances;
pub mod jobs;
pub mod license;
pub mod mcp_server;
mod media_uploads;
pub mod metrics;
mod migration_chunks;
pub mod migrations;
pub mod mobile_sync;
pub mod model_pricing;
#[allow(clippy::needless_for_each)]
pub mod openapi;
pub(crate) mod placement;
pub mod plugins;
pub mod pools;
pub mod preflight;
pub mod progress_share;
pub(crate) mod prompts;
pub(crate) mod public_http;
pub mod queue_dispatch;
pub mod queue_routing;
pub mod rate_limit;
pub mod receipts;
pub mod releases;
pub mod request_id;
pub mod rollback;
pub mod security;
pub mod sequences;
pub mod sessions;
pub mod stream_limits;
pub mod streaming;
pub mod sub_tenants;
pub mod telemetry;
pub mod test_harness;
pub mod triggers;
pub mod usage;
pub mod webhook_outbox;
pub(crate) mod webhook_verify;
pub mod webhooks;
pub mod workbench;
pub mod workers;

use serde::Serialize;
use std::sync::Arc;

use axum::Router;
use orch8_engine::circuit_breaker::CircuitBreakerRegistry;
use orch8_storage::StorageBackend;
use orch8_types::config::ExternalizationMode;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

/// Default ceiling on concurrent SSE streams per process.
pub const DEFAULT_MAX_CONCURRENT_STREAMS: usize = 256;

/// Canonical API version prefix. All versioned endpoints live under this path.
/// Operational endpoints (health, metrics) remain at the root.
pub const API_V1_PREFIX: &str = "/api/v1";
/// RFC 9745 structured-date marking the unversioned compatibility mount as
/// deprecated since 2026-01-01T00:00:00Z.
pub const UNVERSIONED_DEPRECATION: &str = "@1767225600";
/// RFC 8594 HTTP-date after which the unversioned compatibility mount may be
/// removed. Canonical `/api/v1` routes do not carry this header.
pub const UNVERSIONED_SUNSET: &str = "Sat, 01 Jan 2028 00:00:00 GMT";

/// Canonical cursor-capable response envelope for list endpoints.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct Page<T> {
    pub items: Vec<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

impl<T: Serialize> Page<T> {
    pub fn from_vec(mut items: Vec<T>, limit: u32) -> Self {
        let has_more = items.len() > limit as usize;
        if has_more {
            items.truncate(limit as usize);
        }
        Self {
            items,
            next_cursor: None,
            has_more,
        }
    }
}

/// Backwards-compatible type name; new endpoints should use [`Page`].
pub type PaginatedResponse<T> = Page<T>;

/// Shared application state injected into all handlers.
#[derive(Clone)]
pub struct AppState {
    pub storage: Arc<dyn StorageBackend>,
    pub shutdown: CancellationToken,
    pub max_context_bytes: u32,
    pub externalization_mode: ExternalizationMode,
    /// External-worker lease duration advertised by REST polling.
    pub worker_lease_secs: u64,
    /// Recommended heartbeat cadence advertised by REST polling.
    pub worker_heartbeat_interval_secs: u64,
    pub circuit_breakers: Option<Arc<CircuitBreakerRegistry>>,
    pub stream_limiter: Arc<Semaphore>,
    /// Optional publisher for manifest/sequence publishing.
    pub publisher: Option<Arc<orch8_publisher::SequencePublisher>>,
    pub push_provider: Arc<dyn orch8_push::PushProvider>,
    /// Signing and retry policy for this server's outbox, independent of any
    /// scheduler or other embedded engine in the process.
    pub webhook_config: Arc<orch8_types::config::WebhookConfig>,
    pub mobile_sync_enabled: bool,
    /// Resolve `credentials://` references for `/mobile/sync`
    /// `step_delegations` and hand the plaintext back to the device
    /// (`ORCH8_MOBILE_SYNC_RESOLVE_CREDENTIALS`, default off). Device
    /// credentials live in app binaries, so this is opt-in; device sessions
    /// are refused regardless.
    pub mobile_sync_resolve_credentials: bool,
    /// Provider-neutral tenant plan catalog used for API admission.
    pub entitlements: Arc<dyn entitlements::EntitlementProvider>,
    /// Names of handlers the engine executes in-process. Served by
    /// `GET /handlers` alongside externally-registered handler names.
    pub builtin_handlers: Arc<Vec<String>>,
    /// Liveness flag for the engine tick loop. Starts `true`; the engine task
    /// flips it to `false` if `run()` exits (error or clean stop). `/health/ready`
    /// reports 503 when it is `false` so a load balancer stops routing traffic to
    /// a server whose scheduler has died — otherwise the process would keep
    /// answering HTTP while executing nothing.
    pub engine_ready: Arc<std::sync::atomic::AtomicBool>,
    /// Tick heartbeat of the engine running in this process (I-H11). `None`
    /// on roles without an engine. `/health/ready` fails once it is older
    /// than `max(10 × tick, 30 s)`; `/health/live` fails once it is older
    /// than `engine.liveness_stale_secs`, so a wedged scheduler is restarted.
    pub engine_liveness: Option<Arc<orch8_engine::liveness::EngineLiveness>>,
    /// Stable capsule signing and destination payload keys. Absent in
    /// explicitly insecure local mode, where export/import stays disabled.
    pub continuity_crypto: Option<Arc<ContinuityCrypto>>,
    /// Validated once at startup; provenance requests never parse env config.
    pub continuity_trusted_signing_keys: Arc<std::collections::BTreeMap<String, String>>,
    /// Explicit operator-configured federation trust roots, keyed by peer id.
    pub federation_peers: Arc<Vec<orch8_types::continuity_advanced::FederationPeer>>,
    /// Enables bounded fault/state-space lab endpoints. Kept off in
    /// production unless an operator explicitly opts in.
    pub continuity_lab_enabled: bool,
    /// Signs/verifies browser-session tokens (derived from the root API key;
    /// process-random in `--insecure` mode). Must match the key the auth
    /// middleware derives: build it with
    /// [`browser_sessions::BrowserSessionSigner::for_root`].
    pub browser_sessions: browser_sessions::SharedSigner,
    /// Upper bound (bytes of serialized JSON) on a step output reported by a
    /// browser runtime. Browser output is untrusted page data.
    pub browser_output_max_bytes: usize,
    /// Embed-token signer, embed CORS origins and the offline-verified
    /// license (soft enforcement). Default: embedding disabled, unlicensed.
    pub embedded: Arc<embed::EmbeddedRuntime>,
}

impl AppState {
    /// Signer for provenance entries (the continuity signing key), when
    /// continuity crypto is configured.
    #[must_use]
    pub fn provenance_signer(&self) -> Option<orch8_engine::provenance::ProvenanceSigner<'_>> {
        self.continuity_crypto
            .as_deref()
            .map(ContinuityCrypto::provenance_signer)
    }
}

/// Default bound on browser-reported step output (1 MiB).
pub const DEFAULT_BROWSER_OUTPUT_MAX_BYTES: usize =
    orch8_engine::worker_completion::DEFAULT_BROWSER_OUTPUT_MAX_BYTES;

#[derive(Clone)]
pub struct ContinuityCrypto {
    pub signing_key: ed25519_dalek::SigningKey,
    pub payload_encryptor: orch8_types::encryption::FieldEncryptor,
    pub signing_key_id: String,
    pub encryption_key_id: String,
}

impl std::fmt::Debug for ContinuityCrypto {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ContinuityCrypto")
            .field("signing_key", &"<redacted>")
            .field("payload_encryptor", &"<redacted>")
            .field("signing_key_id", &self.signing_key_id)
            .field("encryption_key_id", &self.encryption_key_id)
            .finish()
    }
}

impl ContinuityCrypto {
    /// The provenance signer backed by this continuity signing key.
    #[must_use]
    pub fn provenance_signer(&self) -> orch8_engine::provenance::ProvenanceSigner<'_> {
        orch8_engine::provenance::ProvenanceSigner {
            key_id: &self.signing_key_id,
            signing_key: &self.signing_key,
        }
    }

    /// Derive domain-separated capsule keys from the engine master key. The
    /// derivation is stable across restarts; the master key itself is never
    /// stored in this structure or exposed through debug output.
    pub fn from_master_key(hex_key: &str) -> Result<Self, String> {
        use sha2::{Digest, Sha256};

        let hex_lower = hex_key.to_ascii_lowercase();
        let payload_encryptor = orch8_types::encryption::FieldEncryptor::from_hex_key(&hex_lower)
            .map_err(|error| error.to_string())?;
        let mut signing_hasher = Sha256::new();
        signing_hasher.update(b"orch8-continuity-signing-v1\0");
        signing_hasher.update(hex_lower.as_bytes());
        let digest = signing_hasher.finalize();
        let seed: [u8; 32] = digest
            .as_slice()
            .try_into()
            .map_err(|_| "derived signing seed has an invalid length".to_owned())?;
        let signing_key = ed25519_dalek::SigningKey::from_bytes(&seed);
        let signing_key_id = short_key_id(&signing_key.verifying_key().to_bytes());
        let encryption_key_id = short_key_id(hex_key.as_bytes());
        Ok(Self {
            signing_key,
            payload_encryptor,
            signing_key_id: format!("continuity-signing-{signing_key_id}"),
            encryption_key_id: format!("continuity-payload-{encryption_key_id}"),
        })
    }
}

fn short_key_id(value: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;

    let digest = Sha256::digest(value);
    let mut output = String::with_capacity(16);
    for byte in digest.iter().take(8) {
        write!(&mut output, "{byte:02x}").expect("writing to String cannot fail");
    }
    output
}

/// Compute the built-in handler name list for [`AppState::builtin_handlers`].
///
/// Builds a throwaway [`orch8_engine::handlers::HandlerRegistry`] with all
/// built-ins registered and returns its sorted name list.
#[must_use]
pub fn builtin_handler_names() -> Vec<String> {
    let mut registry = orch8_engine::handlers::HandlerRegistry::new();
    orch8_engine::handlers::builtin::register_builtins(&mut registry);
    registry
        .handler_names()
        .into_iter()
        .map(ToString::to_string)
        .collect()
}

/// Assemble the versioned API sub-router (without state applied).
///
/// This is the set of business-logic routes that belong under `/api/v1`.
/// Operational endpoints (health, metrics, swagger) are **not** included.
fn api_routes() -> Router<AppState> {
    Router::new()
        .merge(sequences::routes())
        .merge(releases::routes())
        .merge(preflight::routes())
        .merge(approvals::routes())
        .merge(progress_share::routes())
        .merge(alerts::routes())
        .merge(instances::routes())
        .merge(jobs::routes())
        .merge(diagnosis::routes())
        .merge(dlq_groups::routes())
        .merge(events::routes())
        .merge(inspect::routes())
        .merge(workbench::routes())
        .merge(cron::routes())
        .merge(workers::routes())
        .merge(pools::routes())
        .merge(sessions::routes())
        .merge(cluster::routes())
        .merge(changes::routes())
        .merge(continuity::routes())
        .merge(dataflow::routes())
        .merge(triggers::routes())
        .merge(plugins::routes())
        .merge(media_uploads::routes())
        .merge(credentials::routes())
        .merge(api_keys::routes())
        .merge(telemetry::routes())
        .merge(rollback::routes())
        .merge(usage::routes())
        .merge(prompts::routes())
        .merge(budgets::routes())
        .merge(webhook_outbox::routes())
        .merge(queue_routing::routes())
        .merge(placement::routes())
        .merge(queue_dispatch::routes())
        .merge(mcp_server::routes())
        .merge(browser_sessions::routes())
        .merge(device_sessions::routes())
        .merge(sub_tenants::routes())
        .merge(embed::routes())
        .merge(license::routes())
        .merge(receipts::routes())
        .merge(migrations::routes())
        .merge(federation::routes())
}

/// Build the axum router with all routes.
///
/// Business-logic routes are served under `/api/v1/...` (canonical) and also
/// at the bare path (`/...`) for backward compatibility with existing clients.
/// The bare-path mount is deprecated and will be removed in a future major
/// release.
pub fn build_router(state: AppState) -> Router {
    let mut api = api_routes();

    if state.mobile_sync_enabled {
        api = api.merge(mobile_sync::routes());
    }
    // EM-11: the sub-tenant header scopes only a handful of routes; refuse it
    // elsewhere rather than silently ignoring it.
    let api = api.layer(axum::middleware::from_fn(
        sub_tenants::reject_unhonoured_sub_tenant_header,
    ));
    // Soft license enforcement: annotates responses, never blocks.
    let api = api.layer(axum::middleware::from_fn_with_state(
        state.clone(),
        license::soft_enforcement,
    ));

    Router::new()
        // Canonical versioned mount — clients should migrate to these paths.
        .nest(API_V1_PREFIX, api.clone())
        // Backward-compat: keep the same routes at the root so existing
        // clients and SDKs continue to work during the migration window.
        // TODO(v2): remove this bare merge once all clients use /api/v1.
        .merge(mark_unversioned_deprecated(api))
        // NOTE: health/info routes are intentionally NOT mounted here.
        // `orch8-server` mounts them *after* the auth layers so liveness/
        // readiness probes stay reachable when an API key is configured.
        // Mounting them here too would double-register the handlers (axum
        // panics on overlapping routes) and would also place them behind
        // auth. The test harness mounts them separately.
        .with_state(state)
}

/// Public, unauthenticated, token-addressed routes: approval magic links,
/// the Slack interactivity endpoint, and public progress links. Like
/// [`webhooks::public_routes`], the server merges these *outside* the
/// API-key and tenant middleware; each handler authenticates its own token.
pub fn public_routes() -> Router<AppState> {
    Router::new()
        .merge(approval_actions::public_routes())
        .merge(progress_share::public_routes())
}

/// Build the hardened continuity-gateway surface.
///
/// Only canonical versioned continuity routes are mounted: no general
/// management API, legacy aliases, Swagger, webhooks, or mobile endpoints.
/// Operational health is attached by `orch8-server` outside this router.
pub fn build_continuity_gateway_router(state: AppState) -> Router {
    Router::new()
        .nest(
            API_V1_PREFIX,
            continuity::routes().merge(federation::routes()),
        )
        .with_state(state)
}

/// Add standards-based migration metadata to a legacy unversioned router.
/// Exported so server-owned route groups (for example circuit breakers) use
/// the exact same lifecycle contract as routes assembled by [`build_router`].
pub fn mark_unversioned_deprecated<S>(router: Router<S>) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    router.layer(axum::middleware::from_fn(unversioned_lifecycle_headers))
}

async fn unversioned_lifecycle_headers(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let successor = format!("{API_V1_PREFIX}{}", request.uri());
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(
        axum::http::header::HeaderName::from_static("deprecation"),
        axum::http::header::HeaderValue::from_static(UNVERSIONED_DEPRECATION),
    );
    headers.insert(
        axum::http::header::HeaderName::from_static("sunset"),
        axum::http::header::HeaderValue::from_static(UNVERSIONED_SUNSET),
    );
    if let Ok(value) = axum::http::header::HeaderValue::from_str(&format!(
        "<{successor}>; rel=\"successor-version\""
    )) {
        headers.insert(axum::http::header::LINK, value);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::PaginatedResponse;

    #[test]
    fn paginated_response_marks_more_only_when_an_extra_row_was_fetched() {
        let exact = PaginatedResponse::from_vec(vec![1, 2], 2);
        assert!(!exact.has_more);
        assert_eq!(exact.items, vec![1, 2]);

        let extra = PaginatedResponse::from_vec(vec![1, 2, 3], 2);
        assert!(extra.has_more);
        assert_eq!(extra.items, vec![1, 2]);
    }
}
