use super::*;

#[derive(Debug, Deserialize)]
pub(super) struct CreateStreamRequest {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    ttl_seconds: u32,
}

pub(super) async fn create_stream(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<CreateStreamRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if !(1..=86_400).contains(&body.ttl_seconds) {
        return Err(ApiError::InvalidArgument(
            "stream ttl_seconds must be between 1 and 86400".into(),
        ));
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, body.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    let now = Utc::now();
    let stream = ContinuityStream {
        stream_id: StreamId::new(),
        tenant_id,
        continuity_id: body.continuity_id,
        epoch: execution.epoch,
        created_at: now,
        expires_at: now + Duration::seconds(i64::from(body.ttl_seconds)),
    };
    async {
        state
            .storage
            .continuity()?
            .create_continuity_stream(&stream)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity stream"))?;
    Ok((StatusCode::CREATED, Json(stream)))
}

#[derive(Debug, Deserialize)]
pub(super) struct AppendStreamFrameRequest {
    tenant_id: TenantId,
    sequence: u64,
    checkpoint_sha256: String,
    payload: serde_json::Value,
}

pub(super) async fn append_stream_frame(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<StreamId>,
    Json(body): Json<AppendStreamFrameRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.checkpoint_sha256.len() != 64
        || !body
            .checkpoint_sha256
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(ApiError::InvalidArgument(
            "checkpoint_sha256 must be a 64-character hexadecimal digest".into(),
        ));
    }
    let payload_bytes = serde_json::to_vec(&body.payload)
        .map_err(|error| ApiError::InvalidArgument(error.to_string()))?;
    if payload_bytes.len() > 64 * 1024 {
        return Err(ApiError::PayloadTooLarge(
            "stream frame payload exceeds 64 KiB".into(),
        ));
    }
    let stream = async {
        state
            .storage
            .continuity()?
            .get_continuity_stream(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity stream"))?
    .ok_or_else(|| ApiError::NotFound(format!("continuity stream {id}")))?;
    let now = Utc::now();
    if stream.expires_at <= now {
        return Err(ApiError::Conflict("continuity stream has expired".into()));
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, stream.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    if execution.epoch != stream.epoch {
        return Err(ApiError::Conflict(
            "stream belongs to a stale execution epoch".into(),
        ));
    }
    let frame = StreamFrame {
        stream_id: id,
        tenant_id,
        continuity_id: stream.continuity_id,
        epoch: stream.epoch,
        sequence: body.sequence,
        checkpoint_sha256: body.checkpoint_sha256,
        state: StreamFrameState::Committed,
        payload: body.payload,
        created_at: now,
        expires_at: stream.expires_at,
    };
    let appended = async {
        state
            .storage
            .continuity()?
            .append_stream_frame(&frame)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "stream frame"))?;
    if !appended {
        return Err(ApiError::Conflict(
            "stream frame epoch, expiry, or sequence is stale".into(),
        ));
    }
    Ok((StatusCode::CREATED, Json(frame)))
}

#[derive(Debug, Deserialize)]
pub(super) struct StreamFramesQuery {
    tenant_id: String,
    after_sequence: Option<u64>,
    limit: Option<u32>,
}

pub(super) async fn list_stream_frames(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<StreamId>,
    Query(query): Query<StreamFramesQuery>,
) -> Result<Json<Vec<StreamFrame>>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    if async {
        state
            .storage
            .continuity()?
            .get_continuity_stream(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity stream"))?
    .is_none()
    {
        return Err(ApiError::NotFound(format!("continuity stream {id}")));
    }
    let frames = async {
        state
            .storage
            .continuity()?
            .list_stream_frames(
                &tenant_id,
                id,
                query.after_sequence,
                Utc::now(),
                query.limit.unwrap_or(1_000).min(1_000),
            )
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "stream frames"))?;
    Ok(Json(frames))
}

#[derive(Debug, Deserialize)]
pub(super) struct StreamWindowsQuery {
    tenant_id: String,
    kind: String,
    width_ms: Option<u64>,
    slide_ms: Option<u64>,
    gap_ms: Option<u64>,
    offset_ms: Option<i64>,
    after_sequence: Option<u64>,
    frame_limit: Option<u32>,
}

pub(super) async fn list_stream_windows(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<StreamId>,
    Query(query): Query<StreamWindowsQuery>,
) -> Result<Json<Vec<orch8_types::continuity::StreamWindow>>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    if async {
        state
            .storage
            .continuity()?
            .get_continuity_stream(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity stream"))?
    .is_none()
    {
        return Err(ApiError::NotFound(format!("continuity stream {id}")));
    }
    let spec = match query.kind.as_str() {
        "tumbling" => orch8_engine::stream_windows::WindowSpec::Tumbling {
            width_ms: query.width_ms.ok_or_else(|| {
                ApiError::InvalidArgument("tumbling windows require width_ms".into())
            })?,
            offset_ms: query.offset_ms.unwrap_or(0),
        },
        "sliding" => orch8_engine::stream_windows::WindowSpec::Sliding {
            width_ms: query.width_ms.ok_or_else(|| {
                ApiError::InvalidArgument("sliding windows require width_ms".into())
            })?,
            slide_ms: query.slide_ms.ok_or_else(|| {
                ApiError::InvalidArgument("sliding windows require slide_ms".into())
            })?,
        },
        "session" => orch8_engine::stream_windows::WindowSpec::Session {
            gap_ms: query.gap_ms.ok_or_else(|| {
                ApiError::InvalidArgument("session windows require gap_ms".into())
            })?,
        },
        _ => {
            return Err(ApiError::InvalidArgument(
                "window kind must be tumbling, sliding, or session".into(),
            ));
        }
    };
    let frames = async {
        state
            .storage
            .continuity()?
            .list_stream_frames(
                &tenant_id,
                id,
                query.after_sequence,
                Utc::now(),
                query.frame_limit.unwrap_or(1_000).min(1_000),
            )
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "stream frames"))?;
    let windows =
        orch8_engine::stream_windows::evaluate(&frames, spec).map_err(ApiError::InvalidArgument)?;
    Ok(Json(windows))
}

#[derive(Debug, Deserialize)]
pub(super) struct RetractStreamRequest {
    tenant_id: TenantId,
    epoch: ExecutionEpoch,
    after_sequence: u64,
}

#[derive(Debug, Serialize)]
pub(super) struct RetractStreamResponse {
    retracted: u64,
}

pub(super) async fn retract_stream_frames(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<StreamId>,
    Json(body): Json<RetractStreamRequest>,
) -> Result<Json<RetractStreamResponse>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let stream = async {
        state
            .storage
            .continuity()?
            .get_continuity_stream(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity stream"))?
    .ok_or_else(|| ApiError::NotFound(format!("continuity stream {id}")))?;
    if stream.epoch != body.epoch {
        return Err(ApiError::Conflict("stream epoch does not match".into()));
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, stream.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    if execution.epoch != stream.epoch {
        return Err(ApiError::Conflict(
            "stream belongs to a stale execution epoch".into(),
        ));
    }
    let retracted = async {
        state
            .storage
            .continuity()?
            .retract_stream_frames(&tenant_id, id, body.epoch, body.after_sequence)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "stream frames"))?;
    Ok(Json(RetractStreamResponse { retracted }))
}
