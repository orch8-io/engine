//! Webhook outbox management.
//!
//! When an outbound webhook exhausts its retries the engine parks it instead of
//! dropping it. These operator endpoints list parked deliveries, redeliver one
//! (a fresh send-with-retry pass through the engine's webhook config), and
//! discard one. The outbox is global (webhook config is operator-level, not
//! per-tenant), so these endpoints are not tenant-scoped.

use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use utoipa::ToSchema;
use uuid::Uuid;

use orch8_types::webhook_outbox::{ParkedWebhookSummary, WebhookOutboxEntry, WebhookOutboxStatus};

use crate::AppState;
use crate::api_keys::require_admin;
use crate::auth::OptionalAdmin;
use crate::error::ApiError;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/webhooks/outbox", get(list_outbox))
        .route(
            "/webhooks/outbox/inventory/page",
            get(parked_webhook_inventory_page),
        )
        .route(
            "/webhooks/outbox/{id}",
            get(get_parked_webhook).delete(discard_outbox),
        )
        .route("/webhooks/outbox/{id}/parked", delete(discard_still_parked))
        .route(
            "/webhooks/outbox/for-delivery/{id}",
            get(list_parked_webhooks_for_delivery),
        )
        .route("/webhooks/outbox/{id}/redeliver", post(redeliver_outbox))
        .route(
            "/webhooks/outbox/{id}/redeliver-preview",
            get(redeliver_preview),
        )
        .route("/webhooks/deliveries", get(list_deliveries))
        .route("/webhooks/deliveries/{delivery_id}", get(get_delivery))
}

#[derive(Deserialize)]
pub(crate) struct ListOutboxQuery {
    #[serde(default = "default_limit")]
    limit: u32,
}

fn default_limit() -> u32 {
    100
}

#[derive(serde::Serialize, ToSchema)]
pub struct RedeliverResponse {
    /// Whether the redelivery succeeded (and the outbox row was removed).
    redelivered: bool,
    /// The new attempt group recorded for this redelivery pass — inspect
    /// it via `GET /webhooks/deliveries/{delivery_id}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery_id: Option<Uuid>,
}

#[utoipa::path(get, path = "/webhooks/outbox", tag = "webhooks",
    params(("limit" = Option<u32>, Query, description = "Max rows (default 100, max 1000)")),
    responses((status = 200, description = "Parked webhook deliveries",
        body = Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>))
)]
pub(crate) async fn list_outbox(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Query(q): Query<ListOutboxQuery>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let limit = q.limit.clamp(1, 1000);
    let entries = state
        .storage
        .list_webhook_outbox(limit)
        .await
        .map_err(|e| ApiError::from_storage(e, "webhook_outbox"))?;
    Ok(Json(entries))
}

const PARKED_WEBHOOK_PAGE_SIZE: u32 = 250;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ParkedWebhookInventoryQuery {
    after: Option<Uuid>,
}

#[derive(serde::Serialize, ToSchema)]
pub struct ParkedWebhookInventoryPage {
    #[schema(required = true)]
    after: Option<Uuid>,
    items: Vec<ParkedWebhookSummary>,
    #[schema(required = true)]
    next_after: Option<Uuid>,
}

#[utoipa::path(get, path = "/webhooks/outbox/inventory/page", tag = "webhooks",
    params(("after" = Option<Uuid>, Query, description = "Exclusive outbox UUID from the previous page")),
    responses(
        (status = 200, description = "Up to 250 parked delivery summaries in ascending UUID order", body = ParkedWebhookInventoryPage),
        (status = 403, description = "Root authorization required"),
    )
)]
pub(crate) async fn parked_webhook_inventory_page(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Query(query): Query<ParkedWebhookInventoryQuery>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let mut items = state
        .storage
        .parked_webhook_inventory_page(query.after, PARKED_WEBHOOK_PAGE_SIZE + 1)
        .await
        .map_err(|error| ApiError::from_storage(error, "webhook_outbox"))?;
    let has_more = items.len() > PARKED_WEBHOOK_PAGE_SIZE as usize;
    items.truncate(PARKED_WEBHOOK_PAGE_SIZE as usize);
    let next_after = items.last().filter(|_| has_more).map(|item| item.id);
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(ParkedWebhookInventoryPage {
            after: query.after,
            items,
            next_after,
        }),
    ))
}

#[derive(serde::Serialize, ToSchema)]
pub struct ParkedWebhookLookup {
    outbox_id: Uuid,
    #[schema(required = true)]
    entry: Option<WebhookOutboxEntry>,
}

#[derive(serde::Serialize, ToSchema)]
pub struct ParkedWebhooksForDelivery {
    delivery_id: Uuid,
    items: Vec<WebhookOutboxEntry>,
    limit: u32,
    at_limit: bool,
}

#[utoipa::path(get, path = "/webhooks/outbox/{id}", tag = "webhooks",
    params(("id" = Uuid, Path, description = "Outbox entry UUID")),
    responses(
        (status = 200, description = "Exact parked row, or null when it is not parked", body = ParkedWebhookLookup),
        (status = 403, description = "Root authorization required"),
    )
)]
pub(crate) async fn get_parked_webhook(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let entry = state
        .storage
        .get_webhook_outbox(id)
        .await
        .map_err(|error| ApiError::from_storage(error, "webhook_outbox"))?
        .filter(|entry| entry.status == WebhookOutboxStatus::Parked);
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(ParkedWebhookLookup {
            outbox_id: id,
            entry,
        }),
    ))
}

#[utoipa::path(get, path = "/webhooks/outbox/for-delivery/{id}", tag = "webhooks",
    params(("id" = Uuid, Path, description = "Previous delivery group UUID")),
    responses(
        (status = 200, description = "Up to 1,000 parked rows for this exact delivery group", body = ParkedWebhooksForDelivery),
        (status = 403, description = "Root authorization required"),
    )
)]
pub(crate) async fn list_parked_webhooks_for_delivery(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let limit = 1000;
    let items = state
        .storage
        .list_parked_webhooks_for_delivery(id, limit)
        .await
        .map_err(|error| ApiError::from_storage(error, "webhook_outbox"))?;
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(ParkedWebhooksForDelivery {
            delivery_id: id,
            at_limit: items.len() == limit as usize,
            items,
            limit,
        }),
    ))
}

#[utoipa::path(delete, path = "/webhooks/outbox/{id}/parked", tag = "webhooks",
    params(("id" = Uuid, Path, description = "Parked entry UUID")),
    responses(
        (status = 204, description = "Parked entry discarded"),
        (status = 403, description = "Root authorization required"),
        (status = 409, description = "The entry is absent or is no longer parked"),
    )
)]
pub(crate) async fn discard_still_parked(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_admin(&admin)?;
    if state
        .storage
        .discard_parked_webhook_outbox(id)
        .await
        .map_err(|error| ApiError::from_storage(error, "webhook_outbox"))?
    {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::Conflict(format!(
            "webhook outbox {id} is no longer parked"
        )))
    }
}

#[utoipa::path(post, path = "/webhooks/outbox/{id}/redeliver", tag = "webhooks",
    params(("id" = Uuid, Path, description = "Parked delivery id")),
    responses(
        (status = 200, description = "Redelivered (row removed)", body = RedeliverResponse),
        (status = 404, description = "No such parked delivery"),
        (status = 409, description = "Delivery is pending or already claimed by the scheduler"),
        (status = 502, description = "Redelivery failed (row kept)"),
    )
)]
pub(crate) async fn redeliver_outbox(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let entry = state
        .storage
        .get_webhook_outbox(id)
        .await
        .map_err(|e| ApiError::from_storage(e, "webhook_outbox"))?
        .ok_or_else(|| ApiError::NotFound(format!("webhook_outbox {id}")))?;

    // Pending/in-flight rows belong to the scheduler. Sending and then
    // deleting one here would bypass its claim fence and duplicate delivery.
    // The scheduler never claims parked rows, so only those are eligible.
    if entry.status != orch8_types::webhook_outbox::WebhookOutboxStatus::Parked {
        return Err(ApiError::Conflict(format!(
            "webhook outbox {id} is not parked; active deliveries cannot be manually redelivered"
        )));
    }

    match orch8_engine::webhooks::redeliver_with_config(
        state.storage.as_ref(),
        &state.webhook_config,
        &entry,
        &state.shutdown,
    )
    .await
    {
        Ok(delivery_id) => {
            // Delivered — remove the parked row.
            state
                .storage
                .delete_webhook_outbox(id)
                .await
                .map_err(|e| ApiError::from_storage(e, "webhook_outbox"))?;
            Ok((
                StatusCode::OK,
                Json(RedeliverResponse {
                    redelivered: true,
                    delivery_id: Some(delivery_id),
                }),
            ))
        }
        Err(reason) => Err(ApiError::BadGateway(format!(
            "redelivery to {} failed: {reason}",
            orch8_engine::outbound::redact_url(&entry.url)
        ))),
    }
}

#[utoipa::path(delete, path = "/webhooks/outbox/{id}", tag = "webhooks",
    params(("id" = Uuid, Path, description = "Parked delivery id")),
    responses((status = 204, description = "Discarded"))
)]
pub(crate) async fn discard_outbox(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    state
        .storage
        .delete_webhook_outbox(id)
        .await
        .map_err(|e| ApiError::from_storage(e, "webhook_outbox"))?;
    Ok(StatusCode::NO_CONTENT)
}

// ---------------------------------------------------------------------------
// Delivery inspector
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
pub(crate) struct ListDeliveriesQuery {
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    event_type: Option<String>,
    #[serde(default)]
    execution_id: Option<Uuid>,
    /// `true` = only delivered, `false` = only failed.
    #[serde(default)]
    delivered: Option<bool>,
    /// Normalized error class of the final attempt (e.g. `timeout`,
    /// `redirect_rejected`, `http_status`).
    #[serde(default)]
    error_class: Option<String>,
    last_attempt_from: Option<String>,
    last_attempt_before: Option<String>,
    #[serde(default)]
    page: bool,
    after_attempt_at: Option<String>,
    after_delivery_id: Option<Uuid>,
    #[serde(default = "default_limit")]
    limit: u32,
}

#[utoipa::path(get, path = "/webhooks/deliveries", tag = "webhooks",
    params(
        ("url" = Option<String>, Query, description = "Filter by endpoint URL"),
        ("event_type" = Option<String>, Query, description = "Filter by event type"),
        ("execution_id" = Option<Uuid>, Query, description = "Filter by exact execution UUID"),
        ("delivered" = Option<bool>, Query, description = "true = delivered, false = failed"),
        ("error_class" = Option<String>, Query, description = "Final-attempt error class"),
        ("last_attempt_from" = Option<String>, Query, description = "Inclusive latest-attempt UTC time (YYYY-MM-DDTHH:MM:SSZ)"),
        ("last_attempt_before" = Option<String>, Query, description = "Exclusive latest-attempt UTC time (YYYY-MM-DDTHH:MM:SSZ)"),
        ("page" = Option<bool>, Query, description = "Request a pagination receipt on the response"),
        ("after_attempt_at" = Option<String>, Query, description = "Canonical latest-attempt timestamp of the last delivery on the previous page"),
        ("after_delivery_id" = Option<Uuid>, Query, description = "Delivery UUID of the last delivery on the previous page"),
        ("limit" = Option<u32>, Query, description = "Max rows (default 100, max 1000)"),
    ),
    responses((status = 200, description = "Delivery summaries, newest first",
        body = Vec<orch8_types::webhook_delivery::WebhookDeliverySummary>,
        headers(
            ("x-orch8-webhook-execution-filter" = String, description = "Confirmed execution UUID when an execution filter was applied"),
            ("x-orch8-webhook-last-attempt-from" = String, description = "Confirmed inclusive lower time bound when supplied"),
            ("x-orch8-webhook-last-attempt-before" = String, description = "Confirmed exclusive upper time bound when supplied"),
            ("x-orch8-webhook-history-has-older" = String, description = "Whether more matching deliveries are available when page=true"),
            ("x-orch8-webhook-history-after" = String, description = "Confirmed continuation timestamp and delivery UUID separated by a comma")
        )))
)]
pub(crate) async fn list_deliveries(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Query(q): Query<ListDeliveriesQuery>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let error_class = match q.error_class.as_deref() {
        None => None,
        Some(s) => Some(
            serde_json::from_value::<orch8_types::webhook_delivery::DeliveryErrorClass>(
                serde_json::Value::String(s.to_string()),
            )
            .map_err(|_| ApiError::InvalidArgument(format!("unknown error_class '{s}'")))?,
        ),
    };
    let last_attempt_from =
        delivery_time_bound(q.last_attempt_from.as_deref(), "last_attempt_from")?;
    let last_attempt_before =
        delivery_time_bound(q.last_attempt_before.as_deref(), "last_attempt_before")?;
    if matches!((last_attempt_from, last_attempt_before), (Some(from), Some(before)) if from >= before)
    {
        return Err(ApiError::InvalidArgument(
            "last_attempt_from must precede last_attempt_before".into(),
        ));
    }
    let after = match (q.after_attempt_at.as_deref(), q.after_delivery_id, q.page) {
        (None, None, _) => None,
        (Some(raw), Some(id), true) => {
            let timestamp = raw
                .parse::<chrono::DateTime<chrono::Utc>>()
                .ok()
                .filter(|time| time.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true) == raw)
                .ok_or_else(|| {
                    ApiError::InvalidArgument(
                        "Use the exact latest-attempt timestamp from the previous page".into(),
                    )
                })?;
            Some((timestamp, id))
        }
        _ => {
            return Err(ApiError::InvalidArgument(
                "Supply both continuation fields with page=true".into(),
            ));
        }
    };
    let filter = orch8_types::webhook_delivery::DeliveryFilter {
        url: q.url,
        event_type: q.event_type,
        instance_id: q.execution_id,
        delivered: q.delivered,
        error_class,
        last_attempt_from,
        last_attempt_before,
        after,
    };
    let limit = q.limit.clamp(1, 1000);
    let mut summaries = state
        .storage
        .list_webhook_deliveries(&filter, limit + u32::from(q.page))
        .await
        .map_err(|e| ApiError::from_storage(e, "webhook_deliveries"))?;
    let has_older = summaries.len() > limit as usize;
    summaries.truncate(limit as usize);
    let mut response = Json(summaries).into_response();
    if q.page {
        response.headers_mut().insert(
            axum::http::header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        );
        response.headers_mut().insert(
            "x-orch8-webhook-history-has-older",
            HeaderValue::from_static(if has_older { "true" } else { "false" }),
        );
        if let (Some(time), Some(id)) = (q.after_attempt_at, q.after_delivery_id) {
            let cursor = format!("{time},{id}");
            response.headers_mut().insert(
                "x-orch8-webhook-history-after",
                HeaderValue::from_str(&cursor)
                    .expect("a validated delivery cursor is a valid header"),
            );
        }
    }
    if let Some(id) = filter.instance_id {
        let value = HeaderValue::from_str(&id.to_string())
            .expect("a canonical UUID is a valid HTTP header value");
        response
            .headers_mut()
            .insert("x-orch8-webhook-execution-filter", value);
    }
    for (header, value) in [
        ("x-orch8-webhook-last-attempt-from", q.last_attempt_from),
        ("x-orch8-webhook-last-attempt-before", q.last_attempt_before),
    ] {
        if let Some(value) = value {
            response.headers_mut().insert(
                header,
                HeaderValue::from_str(&value).expect("a validated UTC timestamp is a valid header"),
            );
        }
    }
    Ok(response)
}

fn delivery_time_bound(
    input: Option<&str>,
    name: &str,
) -> Result<Option<chrono::DateTime<chrono::Utc>>, ApiError> {
    let Some(input) = input else {
        return Ok(None);
    };
    input
        .parse::<chrono::DateTime<chrono::Utc>>()
        .ok()
        .filter(|time| {
            input.len() == 20
                && !input.starts_with("0000")
                && input.as_bytes()[17..19] != *b"60"
                && time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true) == input
        })
        .map(Some)
        .ok_or_else(|| {
            ApiError::InvalidArgument(format!(
                "{name} must be a UTC time in YYYY-MM-DDTHH:MM:SSZ form"
            ))
        })
}

#[utoipa::path(get, path = "/webhooks/deliveries/{delivery_id}", tag = "webhooks",
    params(("delivery_id" = Uuid, Path, description = "Delivery (attempt group) id")),
    responses(
        (status = 200, description = "Attempt timeline for one delivery",
            body = Vec<orch8_types::webhook_delivery::WebhookDeliveryAttempt>),
        (status = 404, description = "No attempts recorded for this delivery"),
    )
)]
pub(crate) async fn get_delivery(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Path(delivery_id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let attempts = state
        .storage
        .get_webhook_delivery_attempts(delivery_id)
        .await
        .map_err(|e| ApiError::from_storage(e, "webhook_deliveries"))?;
    if attempts.is_empty() {
        return Err(ApiError::NotFound(format!("delivery {delivery_id}")));
    }
    Ok(Json(attempts))
}

/// What a redelivery *would* send, without sending it. Secrets never
/// appear: the signature is described, not exposed.
#[derive(serde::Serialize, ToSchema)]
pub struct RedeliverPreview {
    pub url: String,
    pub event_type: String,
    /// Serialized payload size in bytes.
    pub payload_bytes: usize,
    /// Whether the request will carry `X-Orch8-Timestamp` /
    /// `X-Orch8-Signature` HMAC headers.
    pub will_be_signed: bool,
    /// Attempt history of the pass that parked this entry, if linked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_delivery_id: Option<Uuid>,
    /// How many attempts were made before parking.
    pub previous_attempts: i32,
    /// The last error seen before parking.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[utoipa::path(get, path = "/webhooks/outbox/{id}/redeliver-preview", tag = "webhooks",
    params(("id" = Uuid, Path, description = "Parked delivery id")),
    responses(
        (status = 200, description = "What a redelivery would send (no side effect)",
            body = RedeliverPreview),
        (status = 404, description = "No such parked delivery"),
    )
)]
pub(crate) async fn redeliver_preview(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let entry = state
        .storage
        .get_webhook_outbox(id)
        .await
        .map_err(|e| ApiError::from_storage(e, "webhook_outbox"))?
        .ok_or_else(|| ApiError::NotFound(format!("webhook_outbox {id}")))?;
    let payload_bytes = serde_json::to_vec(&entry.payload).map_or(0, |v| v.len());
    let will_be_signed =
        orch8_engine::webhooks::redelivery_will_sign_with_config(&state.webhook_config, &entry);
    Ok(Json(RedeliverPreview {
        url: entry.url,
        event_type: entry.event_type,
        payload_bytes,
        will_be_signed,
        previous_delivery_id: entry.delivery_id,
        previous_attempts: entry.attempts,
        last_error: entry.last_error,
    }))
}
