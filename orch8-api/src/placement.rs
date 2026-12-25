//! Tenant placement policies and global rate budgets (see
//! `docs/PLACEMENT.md`).
//!
//! - `GET|PUT /placement/policies` — the tenant's ordered policy list.
//!   Policies are matched at dispatch and compiled into the step's
//!   capability requirements; residency is never relaxed.
//! - `/rate-budgets` — durable token buckets shared by every node.
//!   Steps declare `"rate_budget": "<key>"`.
//!
//! The tenant is the `X-Tenant-Id` principal, or `?tenant_id=` for the root
//! key (default `default`).

pub(crate) mod plan;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use orch8_types::ids::TenantId;
use orch8_types::placement::{PlacementPolicies, RateBudget, RateBudgetChange, RateBudgetSettings};

use crate::AppState;
use crate::auth::OptionalTenant;
use crate::error::ApiError;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/placement/plan/{id}", get(plan::get_plan))
        .route("/placement/recipes", get(plan::recipes))
        .route("/placement/policies", get(get_policies).put(put_policies))
        .route("/rate-budgets", get(list_budgets))
        .route(
            "/rate-budgets/{key}",
            get(get_budget).put(put_budget).delete(delete_budget),
        )
        .route("/rate-budgets/{key}/change", post(change_budget))
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct TenantQuery {
    tenant_id: Option<String>,
}

fn tenant(tenant_ctx: &OptionalTenant, query: &TenantQuery) -> Result<TenantId, ApiError> {
    crate::auth::enforce_tenant_create(
        tenant_ctx,
        &TenantId::unchecked(query.tenant_id.clone().unwrap_or_default()),
    )
}

#[utoipa::path(get, path = "/placement/policies", tag = "placement",
    params(("tenant_id" = Option<String>, Query, description = "Tenant (root key only; defaults to the X-Tenant-Id principal)")),
    responses((status = 200, description = "The tenant's placement policies", body = PlacementPolicies))
)]
pub(crate) async fn get_policies(
    State(state): State<AppState>,
    tenant_ctx: OptionalTenant,
    Query(query): Query<TenantQuery>,
) -> Result<Json<PlacementPolicies>, ApiError> {
    let tenant_id = tenant(&tenant_ctx, &query)?;
    let policies = state
        .storage
        .get_placement_policies(&tenant_id)
        .await
        .map_err(|e| ApiError::from_storage(e, "placement_policies"))?;
    Ok(Json(policies))
}

#[utoipa::path(put, path = "/placement/policies", tag = "placement",
    params(("tenant_id" = Option<String>, Query, description = "Tenant (root key only; defaults to the X-Tenant-Id principal)")),
    request_body = PlacementPolicies,
    responses(
        (status = 200, description = "Policies replaced", body = PlacementPolicies),
        (status = 400, description = "Invalid policies"),
    )
)]
pub(crate) async fn put_policies(
    State(state): State<AppState>,
    tenant_ctx: OptionalTenant,
    Query(query): Query<TenantQuery>,
    Json(policies): Json<PlacementPolicies>,
) -> Result<Json<PlacementPolicies>, ApiError> {
    let tenant_id = tenant(&tenant_ctx, &query)?;
    policies.validate().map_err(ApiError::InvalidArgument)?;
    state
        .storage
        .put_placement_policies(&tenant_id, &policies)
        .await
        .map_err(|e| ApiError::from_storage(e, "placement_policies"))?;
    orch8_engine::step_placement::invalidate_policies(&tenant_id).await;
    Ok(Json(policies))
}

/// `GET /rate-budgets` response.
#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct RateBudgetList {
    items: Vec<RateBudget>,
}

/// `PUT /rate-budgets/{key}` body.
#[derive(Debug, Deserialize, ToSchema)]
pub(crate) struct RateBudgetRequest {
    /// Bucket size: the maximum burst.
    capacity: u32,
    /// Tokens refilled per second (e.g. `25` for 25 req/s, `0.5` for 30/min).
    refill_per_sec: f64,
}

#[utoipa::path(get, path = "/rate-budgets", operation_id = "list_rate_budgets", tag = "placement",
    params(("tenant_id" = Option<String>, Query, description = "Tenant (root key only)")),
    responses((status = 200, description = "The tenant's rate budgets", body = RateBudgetList))
)]
pub(crate) async fn list_budgets(
    State(state): State<AppState>,
    tenant_ctx: OptionalTenant,
    Query(query): Query<TenantQuery>,
) -> Result<Json<RateBudgetList>, ApiError> {
    let tenant_id = tenant(&tenant_ctx, &query)?;
    let items = state
        .storage
        .list_rate_budgets(&tenant_id)
        .await
        .map_err(|e| ApiError::from_storage(e, "rate_budget"))?;
    Ok(Json(RateBudgetList { items }))
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct RateBudgetLookup {
    tenant_id: TenantId,
    key: String,
    budget: Option<RateBudget>,
    conditional_write: bool,
}

fn budget_lookup(
    tenant_id: TenantId,
    key: String,
    budget: Option<RateBudget>,
) -> Result<Json<RateBudgetLookup>, ApiError> {
    if budget
        .as_ref()
        .is_some_and(|row| row.tenant_id != tenant_id.as_str() || row.key != key)
    {
        return Err(ApiError::Internal(
            "stored rate budget scope differs".into(),
        ));
    }
    Ok(Json(RateBudgetLookup {
        tenant_id,
        key,
        budget,
        conditional_write: true,
    }))
}

#[utoipa::path(get, path = "/rate-budgets/{key}", tag = "placement",
    params(("key" = String, Path, description = "Exact case-sensitive budget key"),
           ("tenant_id" = Option<String>, Query, description = "Tenant (root key only)")),
    responses((status = 200, description = "Scoped budget lookup with a null record for an absent key", body = RateBudgetLookup))
)]
pub(crate) async fn get_budget(
    State(state): State<AppState>,
    tenant_ctx: OptionalTenant,
    Path(key): Path<String>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<RateBudgetLookup>, ApiError> {
    let tenant_id = tenant(&tenant_ctx, &query)?;
    orch8_types::placement::validate_rate_budget_key(&key).map_err(ApiError::InvalidArgument)?;
    let budget = state
        .storage
        .get_rate_budget(&tenant_id, &key)
        .await
        .map_err(|error| ApiError::from_storage(error, "rate_budget"))?;
    budget_lookup(tenant_id, key, budget)
}

#[utoipa::path(post, path = "/rate-budgets/{key}/change", tag = "placement",
    params(( "key" = String, Path, description = "Exact case-sensitive budget key"),
           ("tenant_id" = Option<String>, Query, description = "Tenant (root key only)")),
    request_body = RateBudgetChange,
    responses(
        (status = 200, description = "Scoped stored budget or null after deletion", body = RateBudgetLookup),
        (status = 400, description = "Invalid key or bucket parameters"),
        (status = 409, description = "The reviewed settings differ. No change was applied.", body = crate::error::ErrorEnvelope),
    )
)]
pub(crate) async fn change_budget(
    State(state): State<AppState>,
    tenant_ctx: OptionalTenant,
    Path(key): Path<String>,
    Query(query): Query<TenantQuery>,
    Json(change): Json<RateBudgetChange>,
) -> Result<Json<RateBudgetLookup>, ApiError> {
    fn validate(settings: RateBudgetSettings) -> Result<(), ApiError> {
        orch8_types::placement::validate_rate_budget(settings.capacity, settings.refill_per_sec)
            .map_err(ApiError::InvalidArgument)
    }

    let tenant_id = tenant(&tenant_ctx, &query)?;
    orch8_types::placement::validate_rate_budget_key(&key).map_err(ApiError::InvalidArgument)?;
    match change {
        RateBudgetChange::Create { settings } => validate(settings)?,
        RateBudgetChange::Update { expected, settings } => {
            validate(expected)?;
            validate(settings)?;
        }
        RateBudgetChange::Delete { expected } => validate(expected)?,
    }
    let row = state
        .storage
        .change_rate_budget(&tenant_id, &key, change, Utc::now())
        .await
        .map_err(|error| ApiError::from_storage(error, "rate_budget"))?
        .ok_or(ApiError::RateBudgetChanged)?;
    let mut receipt = budget_lookup(tenant_id, key, Some(row))?;
    if matches!(change, RateBudgetChange::Delete { .. }) {
        receipt.budget = None;
    }
    Ok(receipt)
}

#[utoipa::path(put, path = "/rate-budgets/{key}", tag = "placement",
    params(
        ("key" = String, Path, description = "Budget key, e.g. `stripe-api`"),
        ("tenant_id" = Option<String>, Query, description = "Tenant (root key only)"),
    ),
    request_body = RateBudgetRequest,
    responses(
        (status = 200, description = "Budget created (full) or reshaped", body = RateBudget),
        (status = 400, description = "Invalid key or bucket parameters"),
    )
)]
pub(crate) async fn put_budget(
    State(state): State<AppState>,
    tenant_ctx: OptionalTenant,
    Path(key): Path<String>,
    Query(query): Query<TenantQuery>,
    Json(req): Json<RateBudgetRequest>,
) -> Result<Json<RateBudget>, ApiError> {
    let tenant_id = tenant(&tenant_ctx, &query)?;
    orch8_types::placement::validate_rate_budget_key(&key).map_err(ApiError::InvalidArgument)?;
    orch8_types::placement::validate_rate_budget(req.capacity, req.refill_per_sec)
        .map_err(ApiError::InvalidArgument)?;
    let budget = RateBudget {
        tenant_id: tenant_id.as_str().to_string(),
        key,
        capacity: req.capacity,
        refill_per_sec: req.refill_per_sec,
        tokens: f64::from(req.capacity),
        updated_at: Utc::now(),
    };
    let stored = state
        .storage
        .upsert_rate_budget(&budget)
        .await
        .map_err(|e| ApiError::from_storage(e, "rate_budget"))?;
    Ok(Json(stored))
}

#[utoipa::path(delete, path = "/rate-budgets/{key}", operation_id = "delete_rate_budget", tag = "placement",
    params(
        ("key" = String, Path, description = "Budget key"),
        ("tenant_id" = Option<String>, Query, description = "Tenant (root key only)"),
    ),
    responses((status = 204, description = "Deleted"), (status = 404, description = "Not found"))
)]
pub(crate) async fn delete_budget(
    State(state): State<AppState>,
    tenant_ctx: OptionalTenant,
    Path(key): Path<String>,
    Query(query): Query<TenantQuery>,
) -> Result<StatusCode, ApiError> {
    let tenant_id = tenant(&tenant_ctx, &query)?;
    let deleted = state
        .storage
        .delete_rate_budget(&tenant_id, &key)
        .await
        .map_err(|e| ApiError::from_storage(e, "rate_budget"))?;
    if deleted {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound(format!("rate_budget {key}")))
    }
}
