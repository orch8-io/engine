//! Plugin registry: CRUD management for WASM and gRPC plugins.
//!
//! Plugins map handler names to external implementations.
//! A step with `handler: "wasm://my-plugin"` resolves via the plugin
//! registry to find the `.wasm` module path. Similarly, `grpc://` plugins
//! resolve to a host:port/Service.Method endpoint.

use axum::Router;
use axum::extract::{DefaultBodyLimit, Json, Path, Query, State};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use orch8_types::ids::TenantId;
use orch8_types::plugin::{
    MAX_SHARED_WASM_BYTES, PluginDef, PluginType, WASM_ARTIFACT_SOURCE_PREFIX, WasmArtifactDigest,
};

use crate::AppState;
use crate::error::ApiError;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/plugins", get(list_plugins).post(create_plugin))
        .route("/plugins/modules/gc", post(collect_unused_modules))
        .route(
            "/plugins/modules/{digest}",
            put(upload_module).layer(DefaultBodyLimit::max(MAX_SHARED_WASM_BYTES)),
        )
        .route(
            "/plugins/{name}",
            get(get_plugin).delete(delete_plugin).patch(update_plugin),
        )
        .route(
            "/plugins/registry/by-name",
            get(get_plugin_by_name)
                .delete(delete_plugin_by_name)
                .patch(update_plugin_by_name),
        )
}

#[derive(Deserialize)]
struct PluginNameQuery {
    name: String,
}

impl PluginNameQuery {
    fn target(self) -> Result<Path<String>, ApiError> {
        if self.name.is_empty() || self.name.len() > 255 || self.name.contains('\0') {
            return Err(ApiError::InvalidArgument("Invalid registry key".into()));
        }
        Ok(Path(self.name))
    }
}

fn exact_plugin_response(result: Result<impl IntoResponse, ApiError>) -> Response {
    let mut response = result.into_response();
    // Distinguish a registry miss from an older Engine's unknown route.
    response.headers_mut().insert(
        "x-orch8-component-lookup",
        HeaderValue::from_static("exact-name"),
    );
    response
}

async fn get_plugin_by_name(
    state: State<AppState>,
    tenant: crate::auth::OptionalTenant,
    Query(query): Query<PluginNameQuery>,
) -> Response {
    match query.target() {
        Ok(name) => exact_plugin_response(get_plugin(state, tenant, name).await),
        Err(error) => exact_plugin_response(Err::<(), _>(error)),
    }
}

async fn update_plugin_by_name(
    state: State<AppState>,
    tenant: crate::auth::OptionalTenant,
    Query(query): Query<PluginNameQuery>,
    body: Json<UpdatePluginRequest>,
) -> Response {
    match query.target() {
        Ok(name) => exact_plugin_response(update_plugin(state, tenant, name, body).await),
        Err(error) => exact_plugin_response(Err::<(), _>(error)),
    }
}

async fn delete_plugin_by_name(
    state: State<AppState>,
    tenant: crate::auth::OptionalTenant,
    Query(query): Query<PluginNameQuery>,
) -> Response {
    match query.target() {
        Ok(name) => exact_plugin_response(delete_plugin(state, tenant, name).await),
        Err(error) => exact_plugin_response(Err::<(), _>(error)),
    }
}

#[derive(Debug, Deserialize, ToSchema)]
pub(crate) struct WasmCollectionRequest {
    /// Age in seconds before an unreferenced module can be collected.
    #[serde(default = "default_wasm_collection_grace")]
    grace_seconds: u32,
    /// Maximum number of modules to collect in this batch.
    #[serde(default = "default_wasm_collection_limit")]
    limit: u32,
    /// Delete the selected modules. The default only produces a plan.
    #[serde(default)]
    apply: bool,
}

const fn default_wasm_collection_grace() -> u32 {
    86_400
}
const fn default_wasm_collection_limit() -> u32 {
    32
}

#[utoipa::path(
    post, path = "/plugins/modules/gc", tag = "plugins",
    request_body = WasmCollectionRequest,
    responses((status = 200, description = "Unreferenced modules selected", body = serde_json::Value))
)]
pub(crate) async fn collect_unused_modules(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(query): Query<PluginQuery>,
    Json(request): Json<WasmCollectionRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if !(60..=31_536_000).contains(&request.grace_seconds) || !(1..=100).contains(&request.limit) {
        return Err(ApiError::InvalidArgument(
            "grace_seconds must be 60–31536000 and limit must be 1–100".into(),
        ));
    }
    let tenant = crate::auth::enforce_tenant_create(
        &tenant_ctx,
        &TenantId::unchecked(query.tenant_id.unwrap_or_default()),
    )?;
    let cutoff = chrono::Utc::now() - chrono::Duration::seconds(i64::from(request.grace_seconds));
    let digests = async {
        state
            .storage
            .resources()?
            .collect_unused_wasm_modules(&tenant, cutoff, request.limit, request.apply)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "WASM module collection"))?;
    Ok(Json(
        serde_json::json!({"applied":request.apply,"sha256":digests}),
    ))
}

#[utoipa::path(
    put, path = "/plugins/modules/{digest}", tag = "plugins",
    params(("digest" = String, Path, description = "Lowercase SHA-256 of the WASM binary"),
           ("tenant_id" = Option<String>, Query)),
    request_body(content = Vec<u8>, content_type = "application/wasm"),
    responses((status = 200, description = "Verified source address", body = serde_json::Value),
              (status = 413, description = "Module is too large"))
)]
pub(crate) async fn upload_module(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(digest): Path<String>,
    Query(query): Query<PluginQuery>,
    bytes: axum::body::Bytes,
) -> Result<Json<serde_json::Value>, ApiError> {
    let digest = WasmArtifactDigest::parse(&digest)
        .map_err(|error| ApiError::InvalidArgument(error.into()))?;
    if bytes.len() > 32 * 1024 * 1024 {
        return Err(ApiError::PayloadTooLarge(
            "WASM module exceeds 32 MiB".into(),
        ));
    }
    if !bytes.starts_with(b"\0asm") || WasmArtifactDigest::for_bytes(&bytes) != digest {
        return Err(ApiError::InvalidArgument(
            "WASM artifact content does not match its address".into(),
        ));
    }
    let tenant = crate::auth::enforce_tenant_create(
        &tenant_ctx,
        &TenantId::unchecked(query.tenant_id.unwrap_or_default()),
    )?;
    async {
        state
            .storage
            .resources()?
            .put_shared_wasm_module(tenant.as_str(), &digest, bytes)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "WASM module"))?;
    Ok(Json(serde_json::json!({
        "sha256": digest.as_str(),
        "source": format!("{WASM_ARTIFACT_SOURCE_PREFIX}{}", digest.as_str()),
    })))
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct CreatePluginRequest {
    pub name: String,
    pub plugin_type: PluginType,
    pub source: String,
    #[serde(default)]
    pub tenant_id: String,
    #[serde(default)]
    pub config: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct UpdatePluginRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PluginQuery {
    #[serde(default)]
    pub tenant_id: Option<String>,
}

async fn create_plugin(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<CreatePluginRequest>,
) -> Result<impl IntoResponse, ApiError> {
    if body.name.is_empty() || body.source.is_empty() {
        return Err(ApiError::InvalidArgument(
            "name and source are required".into(),
        ));
    }
    if body.name.len() > 255 {
        return Err(ApiError::InvalidArgument(
            "name must not exceed 255 characters".into(),
        ));
    }
    if body.source.len() > 2048 {
        return Err(ApiError::InvalidArgument(
            "source must not exceed 2048 characters".into(),
        ));
    }
    validate_source(&body.plugin_type, &body.source)?;

    let tenant_id = crate::auth::enforce_tenant_create(
        &tenant_ctx,
        &TenantId::unchecked(body.tenant_id.clone()),
    )?;

    let now = chrono::Utc::now();
    let plugin = PluginDef {
        name: body.name,
        plugin_type: body.plugin_type,
        source: body.source,
        tenant_id: tenant_id.into_string(),
        enabled: true,
        config: body.config,
        description: body.description,
        created_at: now,
        updated_at: now,
    };

    state
        .storage
        .create_plugin(&plugin)
        .await
        .map_err(|e| ApiError::from_storage(e, "plugin"))?;

    Ok((StatusCode::CREATED, Json(plugin)))
}

/// Reject WASM sources that can never be a legitimate module file.
///
/// Defense in depth only — the engine re-validates at load time (regular
/// file, `\0asm` magic, size cap, optional `ORCH8_WASM_PLUGIN_DIR` pin), which
/// is the real boundary since the filesystem can change after registration.
fn validate_source(plugin_type: &PluginType, source: &str) -> Result<(), ApiError> {
    if *plugin_type != PluginType::Wasm {
        return Ok(());
    }
    if WasmArtifactDigest::from_source(source)
        .map_err(|error| ApiError::InvalidArgument(error.into()))?
        .is_some()
    {
        return Ok(());
    }
    let bad = source.chars().any(char::is_control)
        || std::path::Path::new(source)
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
        || ["/proc", "/sys", "/dev"]
            .iter()
            .any(|p| source == *p || source.starts_with(&format!("{p}/")));
    if bad {
        return Err(ApiError::InvalidArgument(
            "wasm plugin source must be a plain filesystem path to a WASM module".into(),
        ));
    }
    Ok(())
}

async fn list_plugins(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(query): Query<PluginQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_ref = crate::auth::scoped_tenant_id(&tenant_ctx, query.tenant_id.as_deref());
    let plugins = state
        .storage
        .list_plugins(tenant_ref.as_ref())
        .await
        .map_err(|e| ApiError::from_storage(e, "plugin"))?;
    Ok(Json(plugins))
}

async fn get_plugin(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let plugin = state
        .storage
        .get_plugin(
            tenant_ctx.as_ref().map(|axum::Extension(c)| &c.tenant_id),
            &name,
        )
        .await
        .map_err(|e| ApiError::from_storage(e, "plugin"))?
        .ok_or_else(|| ApiError::NotFound(format!("plugin '{name}'")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &TenantId::unchecked(plugin.tenant_id.clone()),
        &format!("plugin '{name}'"),
    )?;
    Ok(Json(plugin))
}

async fn update_plugin(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(name): Path<String>,
    Json(body): Json<UpdatePluginRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let mut plugin = state
        .storage
        .get_plugin(
            tenant_ctx.as_ref().map(|axum::Extension(c)| &c.tenant_id),
            &name,
        )
        .await
        .map_err(|e| ApiError::from_storage(e, "plugin"))?
        .ok_or_else(|| ApiError::NotFound(format!("plugin '{name}'")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &TenantId::unchecked(plugin.tenant_id.clone()),
        &format!("plugin '{name}'"),
    )?;

    if let Some(source) = body.source {
        if source.is_empty() || source.len() > 2048 {
            return Err(ApiError::InvalidArgument(
                "source must be 1-2048 characters".into(),
            ));
        }
        validate_source(&plugin.plugin_type, &source)?;
        plugin.source = source;
    }
    if let Some(enabled) = body.enabled {
        plugin.enabled = enabled;
    }
    if let Some(config) = body.config {
        plugin.config = config;
    }
    if let Some(description) = body.description {
        plugin.description = Some(description);
    }
    plugin.updated_at = chrono::Utc::now();

    state
        .storage
        .update_plugin(&plugin)
        .await
        .map_err(|e| ApiError::from_storage(e, "plugin"))?;

    Ok(Json(plugin))
}

async fn delete_plugin(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let plugin = state
        .storage
        .get_plugin(
            tenant_ctx.as_ref().map(|axum::Extension(c)| &c.tenant_id),
            &name,
        )
        .await
        .map_err(|e| ApiError::from_storage(e, "plugin"))?
        .ok_or_else(|| ApiError::NotFound(format!("plugin '{name}'")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &TenantId::unchecked(plugin.tenant_id.clone()),
        &format!("plugin '{name}'"),
    )?;

    state
        .storage
        .delete_plugin_exact(&plugin.tenant_id, &name)
        .await
        .map_err(|e| ApiError::from_storage(e, "plugin"))?;

    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_plugin_lookup_preserves_query_key_and_marks_absence() {
        let uri = "/plugins/registry/by-name?name=grpc%3A%2F%2FWorker%2B%C3%89"
            .parse()
            .unwrap();
        let Query(query) = Query::<PluginNameQuery>::try_from_uri(&uri).unwrap();
        assert_eq!(query.target().unwrap().0, "grpc://Worker+É");
        let missing = exact_plugin_response(Err::<(), _>(ApiError::NotFound("plugin".into())));
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            missing.headers()["x-orch8-component-lookup"],
            HeaderValue::from_static("exact-name")
        );
    }

    #[tokio::test]
    async fn exact_plugin_lookup_mutates_only_the_selected_tenant() {
        let server = crate::test_harness::spawn_test_server().await;
        let client = reqwest::Client::new();
        let registry = format!("{}/plugins", server.v1_url());
        let endpoint = format!("{registry}/registry/by-name");
        let name = "grpc://Invoice+É";
        for tenant in ["Customer:EU", "Customer:US"] {
            let registered = client
                .post(&registry)
                .header("X-Tenant-Id", tenant)
                .json(&serde_json::json!({
                    "name": name,
                    "tenant_id": tenant,
                    "plugin_type": "grpc",
                    "source": "host:50051/Invoice.Call"
                }))
                .send()
                .await
                .unwrap();
            assert_eq!(registered.status(), StatusCode::CREATED);
        }
        let read = |tenant| {
            client
                .get(&endpoint)
                .header("X-Tenant-Id", tenant)
                .query(&[("name", name)])
        };
        let edited = client
            .patch(&endpoint)
            .header("X-Tenant-Id", "Customer:EU")
            .query(&[("name", name)])
            .json(&serde_json::json!({"enabled": false}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert_eq!(edited.headers()["x-orch8-component-lookup"], "exact-name");
        let edited: PluginDef = edited.json().await.unwrap();
        assert_eq!(edited.name, name);
        assert_eq!(edited.tenant_id, "Customer:EU");
        assert!(!edited.enabled);
        let untouched: PluginDef = read("Customer:US")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(untouched.enabled);

        let deleted = client
            .delete(&endpoint)
            .header("X-Tenant-Id", "Customer:EU")
            .query(&[("name", name)])
            .send()
            .await
            .unwrap();
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
        assert_eq!(deleted.headers()["x-orch8-component-lookup"], "exact-name");
        let absent = read("Customer:EU").send().await.unwrap();
        assert_eq!(absent.status(), StatusCode::NOT_FOUND);
        assert_eq!(absent.headers()["x-orch8-component-lookup"], "exact-name");
        assert_eq!(
            read("Customer:US").send().await.unwrap().status(),
            StatusCode::OK
        );
    }

    #[test]
    fn wasm_source_rejects_traversal_pseudo_fs_and_control_chars() {
        for bad in [
            "/proc/self/environ",
            "/dev/zero",
            "/sys/kernel/x",
            "plugins/../../etc/passwd",
            "a\0b.wasm",
            "a\nb.wasm",
        ] {
            assert!(validate_source(&PluginType::Wasm, bad).is_err(), "{bad}");
        }
        assert!(validate_source(&PluginType::Wasm, "/opt/plugins/a.wasm").is_ok());
        assert!(validate_source(&PluginType::Wasm, "/procedures/a.wasm").is_ok());
        // gRPC sources are endpoints, not paths.
        assert!(validate_source(&PluginType::Grpc, "host:50051/Svc.M").is_ok());
    }
}
