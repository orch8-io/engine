use axum::extract::{Path, State};
use axum::routing::{get, put};
use axum::{Json, Router};
use chrono::Utc;
use serde::Deserialize;
use utoipa::ToSchema;
use uuid::Uuid;

use orch8_types::ids::{ResourceKey, TenantId};
use orch8_types::pool::{PoolResource, ResourcePool, RotationStrategy};

use crate::AppState;
use crate::error::ApiError;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/pools", get(list_pools).post(create_pool))
        .route("/pools/{id}", get(get_pool).delete(delete_pool))
        .route(
            "/pools/{pool_id}/resources",
            get(list_resources).post(add_resource),
        )
        .route(
            "/pools/{pool_id}/resources/{resource_id}",
            put(update_resource).delete(delete_resource),
        )
}

#[derive(Deserialize, ToSchema)]
pub(crate) struct CreatePoolRequest {
    pub tenant_id: String,
    pub name: String,
    #[serde(default = "default_strategy")]
    pub strategy: RotationStrategy,
}

const fn default_strategy() -> RotationStrategy {
    RotationStrategy::RoundRobin
}

#[derive(Deserialize, ToSchema)]
pub(crate) struct AddResourceRequest {
    pub resource_key: String,
    pub name: String,
    #[serde(default = "default_weight")]
    pub weight: u32,
    #[serde(default)]
    pub daily_cap: u32,
    #[serde(default)]
    pub warmup_start: Option<String>,
    #[serde(default)]
    pub warmup_days: u32,
    #[serde(default)]
    pub warmup_start_cap: u32,
}

const fn default_weight() -> u32 {
    1
}

fn validate_resource_fields(
    name: &str,
    weight: u32,
    daily_cap: u32,
    warmup_days: u32,
    warmup_start_cap: u32,
) -> Result<(), ApiError> {
    if name.is_empty() || name.len() > 255 {
        return Err(ApiError::InvalidArgument(
            "name must be 1-255 characters".into(),
        ));
    }
    if weight == 0 {
        return Err(ApiError::InvalidArgument(
            "weight must be at least 1".into(),
        ));
    }
    for (field, value) in [
        ("weight", weight),
        ("daily_cap", daily_cap),
        ("warmup_days", warmup_days),
        ("warmup_start_cap", warmup_start_cap),
    ] {
        if value > i32::MAX as u32 {
            return Err(ApiError::InvalidArgument(format!(
                "{field} must be at most {}",
                i32::MAX
            )));
        }
    }
    Ok(())
}

#[derive(Deserialize, ToSchema)]
pub(crate) struct UpdateResourceRequest {
    pub name: Option<String>,
    pub weight: Option<u32>,
    pub enabled: Option<bool>,
    pub daily_cap: Option<u32>,
    pub warmup_start: Option<String>,
    pub warmup_days: Option<u32>,
    pub warmup_start_cap: Option<u32>,
}

#[utoipa::path(
    post, path = "/pools",
    request_body = CreatePoolRequest,
    responses((status = 201, body = ResourcePool)),
    tag = "pools"
)]
pub(crate) async fn create_pool(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(req): Json<CreatePoolRequest>,
) -> Result<(axum::http::StatusCode, Json<ResourcePool>), ApiError> {
    let tenant_id =
        crate::auth::enforce_tenant_create(&tenant_ctx, &TenantId::unchecked(req.tenant_id))?;
    let existing = async {
        state
            .storage
            .resources()?
            .list_resource_pools(&tenant_id)
            .await
    }
    .await?;
    if existing.len() >= 50 {
        return Err(ApiError::InvalidArgument(
            "tenant has reached the maximum of 50 resource pools".into(),
        ));
    }
    let now = Utc::now();
    let pool = ResourcePool {
        id: Uuid::now_v7(),
        tenant_id,
        name: req.name,
        strategy: req.strategy,
        round_robin_index: 0,
        created_at: now,
        updated_at: now,
    };
    async { state.storage.resources()?.create_resource_pool(&pool).await }.await?;
    Ok((axum::http::StatusCode::CREATED, Json(pool)))
}

#[derive(Debug, Deserialize)]
pub(crate) struct ListPoolsQuery {
    tenant_id: Option<String>,
}

#[utoipa::path(
    get, path = "/pools",
    params(("tenant_id" = String, Query, description = "Tenant ID")),
    responses((status = 200, body = Vec<ResourcePool>)),
    tag = "pools"
)]
pub(crate) async fn list_pools(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    axum::extract::Query(query): axum::extract::Query<ListPoolsQuery>,
) -> Result<Json<Vec<ResourcePool>>, ApiError> {
    let tenant_id = crate::auth::scoped_tenant_id(&tenant_ctx, query.tenant_id.as_deref())
        .unwrap_or_else(|| TenantId::unchecked(""));
    let pools = async {
        state
            .storage
            .resources()?
            .list_resource_pools(&tenant_id)
            .await
    }
    .await?;
    Ok(Json(pools))
}

#[utoipa::path(
    get, path = "/pools/{id}",
    responses((status = 200, body = ResourcePool)),
    tag = "pools"
)]
pub(crate) async fn get_pool(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<Uuid>,
) -> Result<Json<ResourcePool>, ApiError> {
    let pool = async { state.storage.resources()?.get_resource_pool(id).await }
        .await?
        .ok_or_else(|| ApiError::NotFound("pool not found".into()))?;
    crate::auth::enforce_tenant_access(&tenant_ctx, &pool.tenant_id, &format!("pool {id}"))?;
    Ok(Json(pool))
}

#[utoipa::path(
    delete, path = "/pools/{id}",
    responses((status = 204)),
    tag = "pools"
)]
pub(crate) async fn delete_pool(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<Uuid>,
) -> Result<axum::http::StatusCode, ApiError> {
    let pool = async { state.storage.resources()?.get_resource_pool(id).await }
        .await?
        .ok_or_else(|| ApiError::NotFound("pool not found".into()))?;
    crate::auth::enforce_tenant_access(&tenant_ctx, &pool.tenant_id, &format!("pool {id}"))?;
    async { state.storage.resources()?.delete_resource_pool(id).await }.await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get, path = "/pools/{pool_id}/resources",
    responses((status = 200, body = Vec<PoolResource>)),
    tag = "pools"
)]
pub(crate) async fn list_resources(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(pool_id): Path<Uuid>,
) -> Result<Json<Vec<PoolResource>>, ApiError> {
    let pool = async { state.storage.resources()?.get_resource_pool(pool_id).await }
        .await?
        .ok_or_else(|| ApiError::NotFound("pool not found".into()))?;
    crate::auth::enforce_tenant_access(&tenant_ctx, &pool.tenant_id, &format!("pool {pool_id}"))?;
    let resources = async {
        state
            .storage
            .resources()?
            .list_pool_resources(pool_id)
            .await
    }
    .await?;
    Ok(Json(resources))
}

#[utoipa::path(
    post, path = "/pools/{pool_id}/resources",
    request_body = AddResourceRequest,
    responses((status = 201, body = PoolResource)),
    tag = "pools"
)]
pub(crate) async fn add_resource(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(pool_id): Path<Uuid>,
    Json(req): Json<AddResourceRequest>,
) -> Result<(axum::http::StatusCode, Json<PoolResource>), ApiError> {
    if req.resource_key.is_empty() || req.resource_key.len() > 255 {
        return Err(ApiError::InvalidArgument(
            "resource_key must be 1-255 characters".into(),
        ));
    }
    validate_resource_fields(
        &req.name,
        req.weight,
        req.daily_cap,
        req.warmup_days,
        req.warmup_start_cap,
    )?;
    let pool = async { state.storage.resources()?.get_resource_pool(pool_id).await }
        .await?
        .ok_or_else(|| ApiError::NotFound("pool not found".into()))?;
    crate::auth::enforce_tenant_access(&tenant_ctx, &pool.tenant_id, &format!("pool {pool_id}"))?;
    let warmup_start = match req.warmup_start {
        Some(s) => Some(
            chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d").map_err(|e| {
                ApiError::InvalidArgument(format!("invalid warmup_start date: {e}"))
            })?,
        ),
        None => None,
    };

    let resource = PoolResource {
        id: Uuid::now_v7(),
        pool_id,
        resource_key: ResourceKey::new(req.resource_key),
        name: req.name,
        weight: req.weight,
        enabled: true,
        daily_cap: req.daily_cap,
        daily_usage: 0,
        daily_usage_date: None,
        warmup_start,
        warmup_days: req.warmup_days,
        warmup_start_cap: req.warmup_start_cap,
        created_at: Utc::now(),
    };
    async {
        state
            .storage
            .resources()?
            .add_pool_resource(&resource)
            .await
    }
    .await?;
    Ok((axum::http::StatusCode::CREATED, Json(resource)))
}

#[utoipa::path(
    put, path = "/pools/{pool_id}/resources/{resource_id}",
    request_body = UpdateResourceRequest,
    responses((status = 200, body = PoolResource)),
    tag = "pools"
)]
pub(crate) async fn update_resource(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((pool_id, resource_id)): Path<(Uuid, Uuid)>,
    Json(req): Json<UpdateResourceRequest>,
) -> Result<Json<PoolResource>, ApiError> {
    let pool = async { state.storage.resources()?.get_resource_pool(pool_id).await }
        .await?
        .ok_or_else(|| ApiError::NotFound("pool not found".into()))?;
    crate::auth::enforce_tenant_access(&tenant_ctx, &pool.tenant_id, &format!("pool {pool_id}"))?;
    let resources = async {
        state
            .storage
            .resources()?
            .list_pool_resources(pool_id)
            .await
    }
    .await?;
    let mut resource = resources
        .into_iter()
        .find(|r| r.id == resource_id)
        .ok_or_else(|| ApiError::NotFound("resource not found".into()))?;

    if let Some(name) = req.name {
        resource.name = name;
    }
    if let Some(weight) = req.weight {
        resource.weight = weight;
    }
    if let Some(enabled) = req.enabled {
        resource.enabled = enabled;
    }
    if let Some(daily_cap) = req.daily_cap {
        resource.daily_cap = daily_cap;
    }
    if let Some(warmup_start) = req.warmup_start {
        resource.warmup_start = Some(
            chrono::NaiveDate::parse_from_str(&warmup_start, "%Y-%m-%d").map_err(|e| {
                ApiError::InvalidArgument(format!("invalid warmup_start date: {e}"))
            })?,
        );
    }
    if let Some(warmup_days) = req.warmup_days {
        resource.warmup_days = warmup_days;
    }
    if let Some(warmup_start_cap) = req.warmup_start_cap {
        resource.warmup_start_cap = warmup_start_cap;
    }

    validate_resource_fields(
        &resource.name,
        resource.weight,
        resource.daily_cap,
        resource.warmup_days,
        resource.warmup_start_cap,
    )?;

    async {
        state
            .storage
            .resources()?
            .update_pool_resource(&resource)
            .await
    }
    .await?;
    Ok(Json(resource))
}

#[utoipa::path(
    delete, path = "/pools/{pool_id}/resources/{resource_id}",
    responses((status = 204)),
    tag = "pools"
)]
pub(crate) async fn delete_resource(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((pool_id, resource_id)): Path<(Uuid, Uuid)>,
) -> Result<axum::http::StatusCode, ApiError> {
    let pool = async { state.storage.resources()?.get_resource_pool(pool_id).await }
        .await?
        .ok_or_else(|| ApiError::NotFound("pool not found".into()))?;
    crate::auth::enforce_tenant_access(&tenant_ctx, &pool.tenant_id, &format!("pool {pool_id}"))?;

    // Delete only resources that belong to THIS pool — the pool id in the
    // URL is part of the authorization scope, so a resource id owned by
    // another pool must 404 and stay untouched (cross-pool guard).
    // Idempotency is preserved for ids that are genuinely gone: re-deleting
    // an already-deleted resource returns 204.
    let resources = async {
        state
            .storage
            .resources()?
            .list_pool_resources(pool_id)
            .await
    }
    .await?;
    if resources.iter().any(|r| r.id == resource_id) {
        async {
            state
                .storage
                .resources()?
                .delete_pool_resource(resource_id)
                .await
        }
        .await?;
        return Ok(axum::http::StatusCode::NO_CONTENT);
    }
    // Not in this pool: distinguish "already gone" (idempotent 204) from
    // "belongs to a different pool" (404).
    let sibling_pools = async {
        state
            .storage
            .resources()?
            .list_resource_pools(&pool.tenant_id)
            .await
    }
    .await?;
    for sibling in sibling_pools {
        if sibling.id == pool_id {
            continue;
        }
        let other = async {
            state
                .storage
                .resources()?
                .list_pool_resources(sibling.id)
                .await
        }
        .await?;
        if other.iter().any(|r| r.id == resource_id) {
            return Err(ApiError::NotFound("resource not found".into()));
        }
    }
    Ok(axum::http::StatusCode::NO_CONTENT)
}
