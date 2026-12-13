//! Tenant-scoped committed instance events and bounded resumable SSE delivery.
use crate::{AppState, error::ApiError};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
};
use orch8_types::ids::InstanceId;
use serde::Deserialize;
use std::{convert::Infallible, time::Duration};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EventsQuery {
    after_seq: Option<u64>,
    limit: Option<u32>,
}

#[utoipa::path(get, path = "/instances/{id}/events", tag = "instances",
    params(("id" = Uuid, Path, description = "Instance ID"),
        ("after_seq" = Option<u64>, Query, description = "Exclusive committed sequence, or Last-Event-ID for SSE"),
        ("limit" = Option<u32>, Query, description = "Page size, 1 to 1000"),
        ("Last-Event-ID" = Option<u64>, Header, description = "Exclusive reconnect sequence for SSE; the greater of Last-Event-ID and after_seq is used")),
    responses((status=200, description="Committed events; Accept: text/event-stream enables resumable SSE with sequence IDs and instance_event JSON data",
            content((Vec<orch8_types::instance_tx::InstanceEvent> = "application/json"), (String = "text/event-stream"))),
        (status=400, description="Invalid cursor or limit"), (status=404, description="Instance not found"),
        (status=410, description="Event history expired; error.details.resume_after gives the earliest usable cursor"),
        (status=429, description="Concurrent event stream limit reached"))) ]
#[allow(clippy::too_many_lines)] // HTTP negotiation shares authorization and cursor validation.
pub(crate) async fn list_instance_events(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Query(query): Query<EventsQuery>,
) -> Result<Response, ApiError> {
    let id = InstanceId::from_uuid(id);
    let instance = state
        .storage
        .get_instance(id)
        .await
        .map_err(|e| ApiError::from_storage(e, "instance"))?
        .ok_or_else(|| ApiError::NotFound(format!("instance {id}")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &instance.tenant_id,
        &format!("instance {id}"),
    )?;
    let stream = headers
        .get("accept")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|item| item.trim().split(';').next() == Some("text/event-stream"))
        });
    let mut after = query.after_seq.unwrap_or(0);
    if stream && let Some(value) = headers.get("last-event-id") {
        let last = value
            .to_str()
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| ApiError::InvalidArgument("invalid Last-Event-ID".into()))?;
        // EventSource reconnects using the original URL and a newer header.
        after = after.max(last);
    }
    if after > i64::MAX as u64 || query.limit.is_some_and(|v| v == 0 || v > 1000) {
        return Err(ApiError::InvalidArgument(
            "invalid event cursor or limit".into(),
        ));
    }
    let limit = query.limit.unwrap_or(100);
    let permit = stream
        .then(|| {
            crate::stream_limits::acquire(&state.stream_limiter, instance.tenant_id.as_str())
                .map_err(|_| {
                    ApiError::RateLimited("concurrent instance event stream limit reached".into())
                })
        })
        .transpose()?;
    // Subscribe before replay so a commit between the initial page and the
    // producer's first wait is retained. All clients share backend hints.
    let commit_hints =
        stream.then(|| orch8_engine::scheduler_wake::subscribe_commits(&state.storage));
    let first = state
        .storage
        .list_instance_events(&instance.tenant_id, id, after, limit)
        .await
        .map_err(|e| ApiError::from_storage(e, "instance events"))?;
    if !stream {
        return Ok(([("cache-control", "no-store")], Json(first)).into_response());
    }
    let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(16);
    tokio::spawn(async move {
        let _permit = permit;
        let shutdown = state.shutdown.clone();
        let producer = async {
            let mut hints = commit_hints.expect("SSE subscription created before replay");
            let mut cursor = after;
            let mut page = first;
            loop {
                let full_page = page.len() == limit as usize;
                for event in page {
                    let Ok(encoded) = Event::default()
                        .event("instance_event")
                        .id(event.sequence.to_string())
                        .json_data(&event)
                    else {
                        return;
                    };
                    // Bound slow clients: disconnect with their last acknowledged cursor intact.
                    match tokio::time::timeout(Duration::from_secs(15), sender.send(Ok(encoded)))
                        .await
                    {
                        Ok(Ok(())) => cursor = event.sequence,
                        _ => return,
                    }
                }
                if sender.is_closed() {
                    return;
                }
                if full_page {
                    // Replay a backlog without adding a delay per page.
                    let Some(events) =
                        committed_page(&state, &instance.tenant_id, id, cursor, limit).await
                    else {
                        return;
                    };
                    page = events;
                    continue;
                }
                loop {
                    // Mark observed hints before the race-closing durable read.
                    // A commit during that read leaves changed() immediately
                    // ready; a commit before it is included in this page.
                    hints.borrow_and_update();
                    let Some(events) =
                        committed_page(&state, &instance.tenant_id, id, cursor, limit).await
                    else {
                        return;
                    };
                    if !events.is_empty() {
                        page = events;
                        break;
                    }
                    tokio::select! {
                        () = shutdown.cancelled() => return,
                        () = sender.closed() => return,
                        changed = hints.changed() => {
                            if changed.is_err() { return; }
                            // Collapse unrelated backend bursts into one read per
                            // 200 ms window. Never delay draining full pages.
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        },
                        // Hints are best effort. Remote/older SQLite writers or
                        // a missed database hint still converge through replay.
                        () = tokio::time::sleep(Duration::from_secs(5)) => {},
                    }
                }
            }
        };
        crate::streaming::run_until_stream_closed(&shutdown, &sender, producer).await;
    });
    Ok((
        [("cache-control", "no-store")],
        Sse::new(tokio_stream::wrappers::ReceiverStream::new(receiver))
            .keep_alive(KeepAlive::new().interval(Duration::from_secs(15))),
    )
        .into_response())
}

async fn committed_page(
    state: &AppState,
    tenant: &orch8_types::ids::TenantId,
    instance: InstanceId,
    cursor: u64,
    limit: u32,
) -> Option<Vec<orch8_types::instance_tx::InstanceEvent>> {
    match state
        .storage
        .list_instance_events(tenant, instance, cursor, limit)
        .await
    {
        Ok(events) => Some(events),
        Err(error) => {
            tracing::warn!(instance_id=%instance,%error,"instance event stream read failed");
            None
        }
    }
}
