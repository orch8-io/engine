use super::*;

#[derive(Debug, Deserialize)]
pub(super) struct HandoffPreviewRequest {
    tenant_id: TenantId,
    destination_runtime_id: RuntimeId,
    #[serde(default)]
    requirements: CapsuleRequirements,
    policy: Option<LocalityPolicy>,
    #[serde(default = "default_classification")]
    classification: DataClassification,
}

#[derive(Debug, Serialize)]
pub(super) struct HandoffPreviewResponse {
    continuity_id: ContinuityId,
    source_runtime_id: RuntimeId,
    destination_runtime_id: RuntimeId,
    compatible: bool,
    findings: Vec<CompatibilityFinding>,
    unresolved_effects: Vec<EffectReceipt>,
    unresolved_effect_count: u64,
    unresolved_effects_truncated: bool,
    placement_decision: PlacementDecision,
    preview_sha256: String,
}

#[derive(Serialize)]
pub(super) struct HandoffPreviewEvidence<'a> {
    continuity_id: ContinuityId,
    epoch: ExecutionEpoch,
    source_runtime_id: RuntimeId,
    destination: &'a RuntimeCapabilities,
    requirements: &'a CapsuleRequirements,
    policy: Option<&'a LocalityPolicy>,
    classification: DataClassification,
    selected_runtime_id: Option<RuntimeId>,
    placement_candidates: &'a [PlacementEvidence],
    compatible: bool,
    findings: &'a [CompatibilityFinding],
    unresolved_effects: &'a [EffectReceipt],
    unresolved_effect_count: u64,
}

pub(super) async fn build_handoff_preview(
    state: &AppState,
    tenant_id: &TenantId,
    continuity_id: ContinuityId,
    destination_runtime_id: RuntimeId,
    requirements: &CapsuleRequirements,
    policy: Option<&LocalityPolicy>,
    classification: DataClassification,
) -> Result<HandoffPreviewResponse, ApiError> {
    orch8_engine::placement::validate_requirements(requirements)
        .map_err(|error| ApiError::InvalidArgument(error.to_string()))?;
    if let Some(policy) = policy {
        orch8_engine::placement::validate_policy(policy)
            .map_err(|error| ApiError::InvalidArgument(error.to_string()))?;
    }
    let execution = state
        .continuity_store("continuity execution")?
        .get_continuity_execution(tenant_id, continuity_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
        .ok_or_else(|| ApiError::NotFound(format!("continuity execution {continuity_id}")))?;
    let destination = state
        .continuity_store("runtime capabilities")?
        .get_runtime_capability(tenant_id, destination_runtime_id, Utc::now())
        .await
        .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?
        .ok_or_else(|| ApiError::NotFound("destination runtime".into()))?;
    let destination = &destination;
    let findings = assess_compatibility(requirements, destination, Utc::now());
    let runtimes = orch8_engine::placement::candidate_runtimes(
        state.storage.as_ref(),
        tenant_id,
        requirements,
        &[execution.owner_runtime_id, destination_runtime_id],
        Utc::now(),
    )
    .await
    .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?;
    let mut placement_decision = orch8_engine::placement::choose_runtime(
        tenant_id.clone(),
        continuity_id,
        execution.epoch,
        requirements,
        policy,
        classification,
        &runtimes,
        Some(execution.owner_runtime_id),
        Utc::now(),
    );
    let effect_status = state
        .continuity_store("effect ledger status")?
        .summarize_effect_receipts(tenant_id, continuity_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "effect ledger status"))?;
    let unresolved_effect_count = effect_status.unresolved_count;
    let unresolved_effects = effect_status.unresolved_sample;
    let destination_allowed = placement_decision.candidates.iter().any(|candidate| {
        candidate.runtime_id == destination_runtime_id && candidate.outcome == PolicyOutcome::Allow
    });
    // An explicit handoff destination overrides soft score preferences (for
    // example, staying on the current runtime), but never hard capability or
    // locality outcomes. The persisted decision records that explicit choice.
    if destination_allowed {
        placement_decision.selected_runtime_id = Some(destination_runtime_id);
    }
    let compatible = destination_allowed
        && findings
            .iter()
            .all(|finding| finding.status != orch8_engine::continuity::CompatibilityStatus::Fail)
        && unresolved_effect_count == 0;
    let evidence = HandoffPreviewEvidence {
        continuity_id,
        epoch: execution.epoch,
        source_runtime_id: execution.owner_runtime_id,
        destination,
        requirements,
        policy,
        classification,
        selected_runtime_id: placement_decision.selected_runtime_id,
        placement_candidates: &placement_decision.candidates,
        compatible,
        findings: &findings,
        unresolved_effects: &unresolved_effects,
        unresolved_effect_count,
    };
    let encoded = serde_json::to_vec(&evidence)
        .map_err(|error| ApiError::Internal(format!("serialize handoff preview: {error}")))?;
    let digest = Sha256::digest(encoded);
    let mut preview_sha256 = String::with_capacity(digest.len() * 2);
    for byte in digest {
        write!(&mut preview_sha256, "{byte:02x}").expect("writing to a String cannot fail");
    }

    Ok(HandoffPreviewResponse {
        continuity_id,
        source_runtime_id: execution.owner_runtime_id,
        destination_runtime_id,
        compatible,
        findings,
        unresolved_effects_truncated: unresolved_effect_count > unresolved_effects.len() as u64,
        unresolved_effects,
        unresolved_effect_count,
        placement_decision,
        preview_sha256,
    })
}

pub(super) async fn handoff_preview(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Json(body): Json<HandoffPreviewRequest>,
) -> Result<Json<HandoffPreviewResponse>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let preview = build_handoff_preview(
        &state,
        &tenant_id,
        id,
        body.destination_runtime_id,
        &body.requirements,
        body.policy.as_ref(),
        body.classification,
    )
    .await?;
    async {
        state
            .storage
            .continuity()?
            .save_placement_decision(&preview.placement_decision)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "placement decision"))?;
    Ok(Json(preview))
}

#[derive(Debug, Deserialize)]
pub(super) struct CreateHandoffRequest {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    destination_runtime_id: RuntimeId,
    #[serde(default)]
    requirements: CapsuleRequirements,
    policy: Option<LocalityPolicy>,
    #[serde(default = "default_classification")]
    classification: DataClassification,
    placement_decision_id: PlacementDecisionId,
    preview_sha256: String,
}

pub(super) async fn create_handoff(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<CreateHandoffRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.preview_sha256.len() != 64
        || !body
            .preview_sha256
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(ApiError::InvalidArgument(
            "preview_sha256 must be a 64-character hexadecimal digest".into(),
        ));
    }
    let authorized = async {
        state
            .storage
            .continuity()?
            .get_placement_decision(&tenant_id, body.placement_decision_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "placement decision"))?
    .ok_or_else(|| ApiError::NotFound("placement decision".into()))?;
    let preview = build_handoff_preview(
        &state,
        &tenant_id,
        body.continuity_id,
        body.destination_runtime_id,
        &body.requirements,
        body.policy.as_ref(),
        body.classification,
    )
    .await?;
    if !preview.compatible {
        return Err(ApiError::Conflict(
            "handoff preview is incompatible or has unresolved effects".into(),
        ));
    }
    if !preview
        .preview_sha256
        .eq_ignore_ascii_case(&body.preview_sha256)
    {
        return Err(ApiError::Conflict(
            "handoff preview is stale or does not match the requested requirements".into(),
        ));
    }
    if authorized.continuity_id != body.continuity_id
        || authorized.tenant_id != tenant_id
        || authorized.epoch != preview.placement_decision.epoch
        || authorized.selected_runtime_id != Some(body.destination_runtime_id)
        || preview.placement_decision.selected_runtime_id != Some(body.destination_runtime_id)
        || authorized.requirements != body.requirements
        || authorized.policy != body.policy
        || authorized.classification != body.classification
        || authorized.policy_version != preview.placement_decision.policy_version
        || authorized.candidates != preview.placement_decision.candidates
    {
        return Err(ApiError::Conflict(
            "placement decision is stale or does not authorize this handoff".into(),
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
    let handoff = ExecutionHandoff {
        id: HandoffId::new(),
        continuity_id: body.continuity_id,
        tenant_id,
        source_runtime_id: execution.owner_runtime_id,
        destination_runtime_id: body.destination_runtime_id,
        expected_epoch: execution.epoch,
        state: HandoffState::Requested,
        capsule_id: None,
        placement_decision_id: Some(body.placement_decision_id),
        preview_sha256: body.preview_sha256,
        version: 0,
        failure_code: None,
        created_at: now,
        updated_at: now,
    };
    async { state.storage.continuity()?.create_handoff(&handoff).await }
        .await
        .map_err(|error| ApiError::from_storage(error, "handoff"))?;
    Ok((StatusCode::CREATED, Json(handoff)))
}

#[derive(Deserialize)]
pub(crate) struct HandoffListQuery {
    tenant_id: String,
    before: Option<HandoffId>,
    limit: Option<u32>,
}

#[derive(Serialize, utoipa::ToSchema)]
pub(crate) struct HandoffPage {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    handoffs: Vec<HandoffSummary>,
    next_before: Option<HandoffId>,
}

/// List saved handoffs for a continuity execution, newest first.
#[utoipa::path(
    get,
    path = "/continuity/executions/{id}/handoffs",
    tag = "continuity",
    params(
        ("id" = ContinuityId, Path, description = "Continuity execution ID"),
        ("tenant_id" = String, Query, description = "Tenant ID"),
        ("before" = Option<HandoffId>, Query, description = "Cursor from the previous page"),
        ("limit" = Option<u32>, Query, description = "Handoffs per page (1–50, default 25)")
    ),
    responses(
        (status = 200, description = "Saved handoffs", body = HandoffPage),
        (status = 404, description = "Continuity execution or cursor not found")
    )
)]
pub(crate) async fn list_handoffs(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<HandoffListQuery>,
) -> Result<Json<HandoffPage>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    if let Some(before) = query.before {
        async {
            state
                .storage
                .continuity()?
                .get_handoff(&tenant_id, before)
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "handoff cursor"))?
        .filter(|handoff| handoff.continuity_id == id)
        .ok_or_else(|| ApiError::NotFound("handoff cursor".into()))?;
    }
    let limit = query.limit.unwrap_or(25).clamp(1, 50);
    let mut handoffs = async {
        state
            .storage
            .continuity()?
            .list_handoffs(&tenant_id, id, query.before, limit + 1)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoffs"))?;
    let next_before = if handoffs.len() > limit as usize {
        handoffs.truncate(limit as usize);
        handoffs.last().map(|handoff| handoff.id)
    } else {
        None
    };
    Ok(Json(HandoffPage {
        tenant_id,
        continuity_id: id,
        handoffs,
        next_before,
    }))
}

#[derive(Deserialize)]
pub(super) struct HandoffQuery {
    tenant_id: String,
    #[serde(default)]
    include_export_requirements: bool,
    #[serde(default)]
    include_export_bundle: bool,
}

#[derive(Serialize)]
pub(super) struct StoredExportRequirements {
    placement_decision_id: PlacementDecisionId,
    requirements: CapsuleRequirements,
}

#[derive(Serialize)]
pub(super) struct HandoffDetail {
    #[serde(flatten)]
    handoff: ExecutionHandoff,
    #[serde(skip_serializing_if = "Option::is_none")]
    export_requirements: Option<StoredExportRequirements>,
    #[serde(skip_serializing_if = "Option::is_none")]
    export_bundle: Option<StoredExportBundle>,
}

async fn authorized_handoff_placement(
    state: &AppState,
    tenant_id: &TenantId,
    handoff: &ExecutionHandoff,
) -> Result<PlacementDecision, ApiError> {
    let placement_id = handoff.placement_decision_id.ok_or_else(|| {
        ApiError::Conflict("handoff is missing dispatch placement evidence".into())
    })?;
    let placement = async {
        state
            .storage
            .continuity()?
            .get_placement_decision(tenant_id, placement_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "placement decision"))?
    .ok_or_else(|| ApiError::Conflict("handoff placement evidence no longer exists".into()))?;
    if placement.id != placement_id
        || placement.tenant_id != *tenant_id
        || placement.continuity_id != handoff.continuity_id
        || placement.epoch != handoff.expected_epoch
        || placement.selected_runtime_id != Some(handoff.destination_runtime_id)
    {
        return Err(ApiError::Conflict(
            "handoff requirements or ownership no longer match placement evidence".into(),
        ));
    }
    Ok(placement)
}

#[derive(Serialize)]
pub(super) struct StoredExportBundle {
    capsule: SignedCapsuleManifest,
    payload_base64: String,
}

async fn read_stored_export_bundle(
    state: &AppState,
    tenant_id: &TenantId,
    handoff: &ExecutionHandoff,
) -> Result<StoredExportBundle, ApiError> {
    let unavailable = || ApiError::Conflict("handoff has no recoverable Engine export".into());
    let capsule_id = handoff
        .capsule_id
        .filter(|_| handoff.state == HandoffState::Exported)
        .ok_or_else(unavailable)?;
    let crypto = state.continuity_crypto.as_ref().ok_or_else(unavailable)?;
    let publishable = || async {
        state
            .storage
            .continuity()?
            .capsule_cut_publishable(tenant_id, capsule_id)
            .await
    };
    if !publishable()
        .await
        .map_err(|error| ApiError::from_storage(error, "capsule cut"))?
    {
        return Err(unavailable());
    }
    let manifest = async {
        state
            .storage
            .continuity()?
            .get_capsule_manifest(tenant_id, capsule_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "capsule manifest"))?
    .ok_or_else(unavailable)?;
    if manifest.capsule_id != capsule_id
        || manifest.tenant_id != *tenant_id
        || manifest.continuity_id != handoff.continuity_id
        || manifest.epoch != handoff.expected_epoch
        || manifest.source_runtime_id != handoff.source_runtime_id
        || manifest.allowed_destination_runtime_id != Some(handoff.destination_runtime_id)
        || manifest.signing_key_id != crypto.signing_key_id
        || manifest.expires_at <= Utc::now()
    {
        return Err(unavailable());
    }
    let payload = async {
        state
            .storage
            .resources()?
            .get_artifact(&manifest.payload_artifact.key)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "capsule payload"))?
    .ok_or_else(unavailable)?;
    let current = async {
        state
            .storage
            .continuity()?
            .get_handoff(tenant_id, handoff.id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoff"))?;
    if current.as_ref() != Some(handoff)
        || manifest.expires_at <= Utc::now()
        || payload.len() as u64 != manifest.payload_artifact.bytes
        || hex_sha256(&payload) != manifest.payload_artifact.sha256
        || !publishable()
            .await
            .map_err(|error| ApiError::from_storage(error, "capsule cut"))?
    {
        return Err(unavailable());
    }
    let capsule = sign_capsule_manifest(manifest, &crypto.signing_key).map_err(|_| {
        ApiError::Internal("stored capsule signature could not be reconstructed".into())
    })?;
    Ok(StoredExportBundle {
        capsule,
        payload_base64: BASE64.encode(payload),
    })
}

pub(super) async fn get_handoff(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<HandoffId>,
    Query(query): Query<HandoffQuery>,
) -> Result<Json<HandoffDetail>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    if query.include_export_requirements && query.include_export_bundle {
        return Err(ApiError::InvalidArgument(
            "choose one handoff projection".into(),
        ));
    }
    let handoff = async {
        state
            .storage
            .continuity()?
            .get_handoff(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoff"))?
    .ok_or_else(|| ApiError::NotFound(format!("handoff {id}")))?;
    let export_requirements = if query.include_export_requirements {
        let placement = authorized_handoff_placement(&state, &tenant_id, &handoff).await?;
        Some(StoredExportRequirements {
            placement_decision_id: placement.id,
            requirements: placement.requirements,
        })
    } else {
        None
    };
    let export_bundle = if query.include_export_bundle {
        Some(read_stored_export_bundle(&state, &tenant_id, &handoff).await?)
    } else {
        None
    };
    Ok(Json(HandoffDetail {
        handoff,
        export_requirements,
        export_bundle,
    }))
}

#[derive(Deserialize)]
pub(super) struct ExportHandoffRequest {
    tenant_id: TenantId,
    #[serde(default)]
    requirements: CapsuleRequirements,
    #[serde(default = "default_capsule_ttl_seconds")]
    expires_in_seconds: u32,
    /// Destination-generated, single-transfer AES-256 key. Keeping this key
    /// out of server configuration lets an isolated runtime decrypt the
    /// transported payload without receiving the engine master key.
    payload_key_base64: Option<TransferPayloadKey>,
}

#[derive(Deserialize)]
#[serde(transparent)]
pub(super) struct TransferPayloadKey(String);

impl TransferPayloadKey {
    fn expose(&self) -> &str {
        &self.0
    }
}

impl Drop for TransferPayloadKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

const fn default_capsule_ttl_seconds() -> u32 {
    300
}

#[derive(Debug, Serialize)]
pub(super) struct ExportHandoffResponse {
    handoff: ExecutionHandoff,
    capsule: SignedCapsuleManifest,
    /// Encrypted capsule artifact transported independently of object storage.
    payload_base64: String,
}

fn transfer_payload_encryptor(
    encoded: &str,
) -> Result<(orch8_types::encryption::FieldEncryptor, String), ApiError> {
    let decoded = Zeroizing::new(
        BASE64
            .decode(encoded)
            .map_err(|_| ApiError::InvalidArgument("payload key is not valid base64".into()))?,
    );
    let key: &[u8; 32] = decoded.as_slice().try_into().map_err(|_| {
        ApiError::InvalidArgument("payload key must decode to exactly 32 bytes".into())
    })?;
    Ok((
        orch8_types::encryption::FieldEncryptor::from_bytes(key),
        format!("continuity-transfer-{}", &hex_sha256(key)[..16]),
    ))
}

async fn mark_capsule_export_failed(
    state: &AppState,
    tenant_id: &TenantId,
    quiescing: &ExecutionHandoff,
    message: String,
) -> ApiError {
    let mut failed = quiescing.clone();
    failed.state = HandoffState::Failed;
    failed.failure_code = Some("CAPSULE_EXPORT_FAILED".into());
    failed.version = quiescing.version.saturating_add(1);
    failed.updated_at = Utc::now();
    let _ = async {
        state
            .storage
            .continuity()?
            .cas_handoff(
                tenant_id,
                quiescing.id,
                HandoffState::Quiescing,
                quiescing.version,
                &failed,
            )
            .await
    }
    .await;
    ApiError::Conflict(message)
}

#[allow(clippy::too_many_lines)] // explicit phases mirror the audited transfer protocol
pub(super) async fn export_handoff(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<HandoffId>,
    Json(body): Json<ExportHandoffRequest>,
) -> Result<Json<ExportHandoffResponse>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if !(1..=3_600).contains(&body.expires_in_seconds) {
        return Err(ApiError::InvalidArgument(
            "expires_in_seconds must be between 1 and 3600".into(),
        ));
    }
    let crypto = state.continuity_crypto.as_ref().ok_or_else(|| {
        ApiError::Unavailable(
            "capsule export is disabled without a configured engine encryption key".into(),
        )
    })?;
    let transfer_crypto = body
        .payload_key_base64
        .as_ref()
        .map(TransferPayloadKey::expose)
        .map(transfer_payload_encryptor)
        .transpose()?;
    let (payload_encryptor, encryption_key_id) = transfer_crypto.as_ref().map_or_else(
        || (&crypto.payload_encryptor, crypto.encryption_key_id.clone()),
        |(encryptor, key_id)| (encryptor, key_id.clone()),
    );
    let handoff = async {
        state
            .storage
            .continuity()?
            .get_handoff(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoff"))?
    .ok_or_else(|| ApiError::NotFound(format!("handoff {id}")))?;
    if !matches!(
        handoff.state,
        HandoffState::Requested | HandoffState::Quiescing | HandoffState::Exported
    ) {
        return Err(ApiError::Conflict(
            "handoff cannot export in its current state".into(),
        ));
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, handoff.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    if execution.owner_runtime_id != handoff.source_runtime_id
        || execution.epoch != handoff.expected_epoch
        || !matches!(
            execution.state,
            OwnershipState::Owned | OwnershipState::Transferring
        )
    {
        return Err(ApiError::Conflict(
            "handoff source ownership has changed".into(),
        ));
    }
    let authorized = authorized_handoff_placement(&state, &tenant_id, &handoff).await?;
    if authorized.requirements != body.requirements {
        return Err(ApiError::Conflict(
            "handoff requirements or ownership no longer match placement evidence".into(),
        ));
    }
    let placement_now = Utc::now();
    let candidates = orch8_engine::placement::candidate_runtimes(
        state.storage.as_ref(),
        &tenant_id,
        &authorized.requirements,
        &[execution.owner_runtime_id, handoff.destination_runtime_id],
        placement_now,
    )
    .await
    .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?;
    let current = orch8_engine::placement::choose_runtime(
        tenant_id.clone(),
        handoff.continuity_id,
        execution.epoch,
        &authorized.requirements,
        authorized.policy.as_ref(),
        authorized.classification,
        &candidates,
        Some(execution.owner_runtime_id),
        placement_now,
    );
    let destination_allowed = current.candidates.iter().any(|candidate| {
        candidate.runtime_id == handoff.destination_runtime_id
            && candidate.outcome == PolicyOutcome::Allow
    });
    if !destination_allowed {
        return Err(ApiError::Conflict(
            "runtime capabilities or locality policy changed before dispatch".into(),
        ));
    }
    let instance = state
        .storage
        .get_instance(execution.current_instance_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "instance"))?
        .ok_or_else(|| ApiError::NotFound("source instance".into()))?;
    if !matches!(
        instance.state,
        orch8_types::instance::InstanceState::Paused
            | orch8_types::instance::InstanceState::Waiting
    ) {
        return Err(ApiError::Conflict(
            "source instance must be paused or durably waiting before export".into(),
        ));
    }
    let in_flight =
        orch8_engine::capsule::open_worker_task_count(state.storage.as_ref(), instance.id)
            .await
            .map_err(|error| ApiError::from_storage(error, "worker tasks"))?;
    if in_flight > 0 {
        return Err(ApiError::Conflict(format!(
            "source instance has {in_flight} pending or claimed worker task(s); \
             wait for them to settle (or cancel them) before export"
        )));
    }
    let now = Utc::now();
    let mut quiescing = handoff.clone();
    if handoff.state == HandoffState::Requested {
        quiescing.state = HandoffState::Quiescing;
        quiescing.version = handoff
            .version
            .checked_add(1)
            .ok_or_else(|| ApiError::Conflict("handoff version exhausted".into()))?;
        quiescing.updated_at = now;
        if !async {
            state
                .storage
                .continuity()?
                .cas_handoff(
                    &tenant_id,
                    id,
                    HandoffState::Requested,
                    handoff.version,
                    &quiescing,
                )
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "handoff"))?
        {
            return Err(ApiError::Conflict("handoff changed concurrently".into()));
        }
    }
    let capsule_result = orch8_engine::capsule::export_paused_capsule(
        state.storage.as_ref(),
        orch8_engine::capsule::CapsuleExportRequest {
            continuity: execution.clone(),
            destination_runtime_id: Some(handoff.destination_runtime_id),
            requirements: body.requirements,
            expires_at: now + Duration::seconds(i64::from(body.expires_in_seconds)),
            signing_key_id: crypto.signing_key_id.clone(),
            encryption_key_id,
        },
        &crypto.signing_key,
        payload_encryptor,
    )
    .await;
    // Publication and read errors may follow a committed source fence. Keep the
    // handoff retryable; only the durable cut decides whether ownership can move.
    let capsule = capsule_result.map_err(|error| ApiError::Conflict(error.to_string()))?;
    let payload = async {
        state
            .storage
            .resources()?
            .get_artifact(&capsule.manifest.payload_artifact.key)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "capsule payload"))?
    .ok_or_else(|| ApiError::Conflict("exported capsule payload is unavailable".into()))?;
    if payload.len() as u64 != capsule.manifest.payload_artifact.bytes
        || hex_sha256(&payload) != capsule.manifest.payload_artifact.sha256
    {
        return Err(ApiError::Conflict(
            "exported capsule payload does not match its signed manifest".into(),
        ));
    }
    if handoff.state == HandoffState::Exported {
        if handoff.capsule_id != Some(capsule.manifest.capsule_id) {
            return Err(ApiError::Conflict("handoff capsule has changed".into()));
        }
        return Ok(Json(ExportHandoffResponse {
            handoff,
            capsule,
            payload_base64: BASE64.encode(payload),
        }));
    }
    let mut exported = quiescing.clone();
    exported.state = HandoffState::Exported;
    exported.capsule_id = Some(capsule.manifest.capsule_id);
    exported.version = quiescing
        .version
        .checked_add(1)
        .ok_or_else(|| ApiError::Conflict("handoff version exhausted".into()))?;
    exported.updated_at = Utc::now();
    let mut transferring = execution.clone();
    transferring.state = OwnershipState::Transferring;
    transferring.updated_at = exported.updated_at;
    orch8_engine::continuity::commit_handoff_export_with_provenance(
        state.storage.as_ref(),
        &quiescing,
        &exported,
        &execution,
        &transferring,
        &capsule.manifest,
        state.provenance_signer(),
    )
    .await
    .map_err(|error| ApiError::Conflict(error.to_string()))?;
    Ok(Json(ExportHandoffResponse {
        handoff: exported,
        capsule,
        payload_base64: BASE64.encode(payload),
    }))
}

#[derive(Deserialize)]
pub(super) struct ImportCapsuleRequest {
    tenant_id: TenantId,
    destination_runtime_id: RuntimeId,
    expected_epoch: ExecutionEpoch,
    destination_instance_id: Option<InstanceId>,
    capsule: SignedCapsuleManifest,
    payload_base64: Option<String>,
    payload_key_base64: Option<TransferPayloadKey>,
}

#[derive(Debug, Serialize)]
pub(super) struct ImportCapsuleResponse {
    instance_id: InstanceId,
    state: &'static str,
}

pub(super) async fn import_capsule(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<ImportCapsuleRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let crypto = state.continuity_crypto.as_ref().ok_or_else(|| {
        ApiError::Unavailable(
            "capsule import is disabled without a configured engine encryption key".into(),
        )
    })?;
    let transfer_crypto = body
        .payload_key_base64
        .as_ref()
        .map(TransferPayloadKey::expose)
        .map(transfer_payload_encryptor)
        .transpose()?;
    let payload_encryptor = transfer_crypto
        .as_ref()
        .map_or(&crypto.payload_encryptor, |(encryptor, _)| encryptor);
    let trusted_key = BASE64.encode(crypto.signing_key.verifying_key().to_bytes());
    let request = orch8_engine::capsule::CapsuleImportRequest {
        tenant_id: &tenant_id,
        destination_runtime_id: body.destination_runtime_id,
        destination_instance_id: body.destination_instance_id,
        expected_epoch: body.expected_epoch,
        trusted_public_keys: &[trusted_key],
        now: Utc::now(),
    };
    let imported = if let Some(encoded) = body.payload_base64 {
        let declared_bytes = usize::try_from(body.capsule.manifest.payload_artifact.bytes)
            .map_err(|_| ApiError::PayloadTooLarge("capsule payload size is unsupported".into()))?;
        let max_sealed_bytes = orch8_types::continuity::CapsulePayload::MAX_ENCODED_BYTES + 64;
        let max_base64_bytes = declared_bytes.saturating_add(2) / 3 * 4;
        if declared_bytes > max_sealed_bytes || encoded.len() > max_base64_bytes {
            return Err(ApiError::PayloadTooLarge(
                "transported capsule payload exceeds protocol bounds".into(),
            ));
        }
        let sealed = BASE64
            .decode(encoded)
            .map_err(|_| ApiError::InvalidArgument("capsule payload is not valid base64".into()))?;
        orch8_engine::capsule::verify_and_import_paused_capsule_bytes(
            state.storage.as_ref(),
            &body.capsule,
            &sealed,
            request,
            payload_encryptor,
        )
        .await
    } else {
        orch8_engine::capsule::verify_and_import_paused_capsule(
            state.storage.as_ref(),
            &body.capsule,
            request,
            payload_encryptor,
        )
        .await
    };
    let (instance, _) = imported.map_err(|error| ApiError::Conflict(error.to_string()))?;
    Ok((
        StatusCode::CREATED,
        Json(ImportCapsuleResponse {
            instance_id: instance.id,
            state: "paused",
        }),
    ))
}

#[derive(Deserialize)]
pub(super) struct AttachDeviceCapsuleRequest {
    tenant_id: TenantId,
    expected_handoff_version: Option<u64>,
    destination_instance_id: InstanceId,
    capsule: SignedCapsuleManifest,
    payload_base64: String,
    payload_key_base64: TransferPayloadKey,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub(crate) struct AttachDeviceCapsuleResponse {
    handoff: ExecutionHandoff,
    destination_instance_id: InstanceId,
}

#[derive(Deserialize)]
#[allow(clippy::struct_field_names)] // field names follow the documented HTTP query
pub(crate) struct DeviceCapsuleAttachmentQuery {
    tenant_id: String,
    capsule_id: CapsuleId,
    destination_instance_id: InstanceId,
}

/// Read the stored handoff and exact destination import binding without transferring ownership.
#[utoipa::path(
    get,
    path = "/continuity/handoffs/{id}/attach-device-capsule",
    tag = "continuity",
    params(
        ("id" = HandoffId, Path, description = "Handoff ID"),
        ("tenant_id" = String, Query, description = "Tenant ID"),
        ("capsule_id" = CapsuleId, Query, description = "Expected capsule ID"),
        ("destination_instance_id" = InstanceId, Query, description = "Expected imported execution ID")
    ),
    responses(
        (status = 200, description = "The handoff reached export and the exact destination import is recorded", body = AttachDeviceCapsuleResponse),
        (status = 404, description = "The exact attachment was not verified")
    )
)]
pub(crate) async fn inspect_device_capsule_attachment(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<HandoffId>,
    Query(query): Query<DeviceCapsuleAttachmentQuery>,
) -> Result<Json<AttachDeviceCapsuleResponse>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let missing = || ApiError::NotFound("device capsule attachment".into());
    let handoff = async {
        state
            .storage
            .continuity()?
            .get_handoff(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoff"))?
    .ok_or_else(missing)?;
    if !matches!(
        handoff.state,
        HandoffState::Exported
            | HandoffState::Accepted
            | HandoffState::Resumed
            | HandoffState::Completed
            | HandoffState::Expired
            | HandoffState::Revoked
    ) || handoff.capsule_id != Some(query.capsule_id)
        || !async {
            state
                .storage
                .continuity()?
                .is_capsule_import_instance(
                    &tenant_id,
                    query.capsule_id,
                    handoff.destination_runtime_id,
                    query.destination_instance_id,
                )
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "capsule import"))?
    {
        return Err(missing());
    }
    Ok(Json(AttachDeviceCapsuleResponse {
        handoff,
        destination_instance_id: query.destination_instance_id,
    }))
}

#[allow(clippy::too_many_lines)] // audited external-runtime transfer phases stay explicit
pub(super) async fn attach_device_capsule(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<HandoffId>,
    Json(body): Json<AttachDeviceCapsuleRequest>,
) -> Result<Json<AttachDeviceCapsuleResponse>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let handoff = async {
        state
            .storage
            .continuity()?
            .get_handoff(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoff"))?
    .ok_or_else(|| ApiError::NotFound(format!("handoff {id}")))?;
    if handoff.state == HandoffState::Exported
        && handoff.capsule_id == Some(body.capsule.manifest.capsule_id)
        && async {
            state
                .storage
                .continuity()?
                .is_capsule_import_instance(
                    &tenant_id,
                    body.capsule.manifest.capsule_id,
                    handoff.destination_runtime_id,
                    body.destination_instance_id,
                )
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "capsule import"))?
    {
        return Ok(Json(AttachDeviceCapsuleResponse {
            handoff,
            destination_instance_id: body.destination_instance_id,
        }));
    }
    if !matches!(
        handoff.state,
        HandoffState::Requested | HandoffState::Quiescing
    ) {
        return Err(ApiError::Conflict(
            "only a requested or recovering handoff can attach a device capsule".into(),
        ));
    }
    let transitions = if handoff.state == HandoffState::Requested {
        2
    } else {
        1
    };
    if body
        .expected_handoff_version
        .is_some_and(|version| version != handoff.version)
        || handoff.version.checked_add(transitions).is_none()
    {
        return Err(ApiError::Conflict(
            "the handoff version cannot be used for this attachment".into(),
        ));
    }
    if handoff.state == HandoffState::Quiescing
        && handoff.capsule_id != Some(body.capsule.manifest.capsule_id)
    {
        return Err(ApiError::Conflict(
            "recovering handoff is bound to another device capsule".into(),
        ));
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, handoff.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    if execution.state != OwnershipState::Owned
        || execution.owner_runtime_id != handoff.source_runtime_id
        || execution.epoch != handoff.expected_epoch
    {
        return Err(ApiError::Conflict(
            "handoff source no longer owns the expected epoch".into(),
        ));
    }
    let now = Utc::now();
    let source_key = async {
        state
            .storage
            .continuity()?
            .get_runtime_capability(&tenant_id, handoff.source_runtime_id, now)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?
    .and_then(|runtime| runtime.capsule_signing_public_key)
    .ok_or_else(|| {
        ApiError::Conflict("source runtime has no live registered capsule signing key".into())
    })?;
    if body.capsule.public_key != source_key
        || body.capsule.manifest.continuity_id != handoff.continuity_id
        || body.capsule.manifest.source_runtime_id != handoff.source_runtime_id
        || body.capsule.manifest.source_instance_id != execution.current_instance_id
        || body.capsule.manifest.epoch != handoff.expected_epoch
        || body.destination_instance_id == execution.current_instance_id
        || body.capsule.manifest.allowed_destination_runtime_id
            != Some(handoff.destination_runtime_id)
    {
        return Err(ApiError::Conflict(
            "device capsule identity does not match the requested handoff".into(),
        ));
    }
    let declared_bytes = usize::try_from(body.capsule.manifest.payload_artifact.bytes)
        .map_err(|_| ApiError::PayloadTooLarge("capsule payload size is unsupported".into()))?;
    let max_sealed_bytes = orch8_types::continuity::CapsulePayload::MAX_ENCODED_BYTES + 64;
    let max_base64_bytes = declared_bytes.saturating_add(2) / 3 * 4;
    if declared_bytes > max_sealed_bytes || body.payload_base64.len() > max_base64_bytes {
        return Err(ApiError::PayloadTooLarge(
            "transported capsule payload exceeds protocol bounds".into(),
        ));
    }
    let sealed = BASE64
        .decode(&body.payload_base64)
        .map_err(|_| ApiError::InvalidArgument("capsule payload is not valid base64".into()))?;
    let (payload_encryptor, _) = transfer_payload_encryptor(body.payload_key_base64.expose())?;
    let quiescing = if handoff.state == HandoffState::Requested {
        let mut next = handoff.clone();
        next.state = HandoffState::Quiescing;
        next.capsule_id = Some(body.capsule.manifest.capsule_id);
        next.version = handoff.version.saturating_add(1);
        next.updated_at = now;
        if !async {
            state
                .storage
                .continuity()?
                .cas_handoff(
                    &tenant_id,
                    id,
                    HandoffState::Requested,
                    handoff.version,
                    &next,
                )
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "handoff"))?
        {
            return Err(ApiError::Conflict("handoff changed concurrently".into()));
        }
        next
    } else {
        handoff.clone()
    };
    let import = orch8_engine::capsule::verify_and_import_paused_capsule_bytes(
        state.storage.as_ref(),
        &body.capsule,
        &sealed,
        orch8_engine::capsule::CapsuleImportRequest {
            tenant_id: &tenant_id,
            destination_runtime_id: handoff.destination_runtime_id,
            destination_instance_id: Some(body.destination_instance_id),
            expected_epoch: handoff.expected_epoch,
            trusted_public_keys: &[source_key],
            now,
        },
        &payload_encryptor,
    )
    .await;
    let (imported, _) = match import {
        Ok(imported) => imported,
        Err(error) => {
            return Err(mark_capsule_export_failed(
                &state,
                &tenant_id,
                &quiescing,
                error.to_string(),
            )
            .await);
        }
    };
    if imported.id != body.destination_instance_id {
        return Err(ApiError::Conflict(
            "the capsule was previously imported to another destination instance".into(),
        ));
    }
    let mut exported = quiescing.clone();
    exported.state = HandoffState::Exported;
    exported.capsule_id = Some(body.capsule.manifest.capsule_id);
    exported.version = quiescing.version.saturating_add(1);
    exported.updated_at = Utc::now();
    let mut transferring = execution.clone();
    transferring.state = OwnershipState::Transferring;
    transferring.updated_at = exported.updated_at;
    orch8_engine::continuity::commit_handoff_export_with_provenance(
        state.storage.as_ref(),
        &quiescing,
        &exported,
        &execution,
        &transferring,
        &body.capsule.manifest,
        state.provenance_signer(),
    )
    .await
    .map_err(|error| ApiError::Conflict(error.to_string()))?;
    Ok(Json(AttachDeviceCapsuleResponse {
        handoff: exported,
        destination_instance_id: body.destination_instance_id,
    }))
}

#[derive(Debug, Deserialize)]
pub(super) struct HandoffActionRequest {
    tenant_id: TenantId,
}

#[derive(Debug, Deserialize)]
pub(super) struct AcceptHandoffRequest {
    tenant_id: TenantId,
    destination_instance_id: InstanceId,
}

#[derive(Debug, Serialize)]
pub(super) struct AcceptHandoffResponse {
    handoff: ExecutionHandoff,
    execution: ContinuityExecution,
}

#[derive(Debug, Deserialize)]
pub(super) struct AcceptExternalHandoffRequest {
    tenant_id: TenantId,
    destination_instance_id: InstanceId,
    capsule_id: CapsuleId,
    token: String,
    signed_grant: SignedContinuationGrant,
}

fn same_grant_claim(stored: &ContinuationGrant, presented: &ContinuationGrant) -> bool {
    let mut normalized = stored.clone();
    normalized.state = ContinuationGrantState::Active;
    normalized.consumed_at = None;
    normalized == *presented
}

async fn authorize_external_accept(
    state: &AppState,
    tenant_id: &TenantId,
    handoff: &ExecutionHandoff,
    signed_grant: &SignedContinuationGrant,
    token: &str,
    now: chrono::DateTime<Utc>,
) -> Result<(), ApiError> {
    let crypto = state.continuity_crypto.as_ref().ok_or_else(|| {
        ApiError::Unavailable(
            "external handoff acceptance is disabled without a configured engine encryption key"
                .into(),
        )
    })?;
    let trusted_key = BASE64.encode(crypto.signing_key.verifying_key().to_bytes());
    verify_signed_continuation_grant(signed_grant, &[trusted_key])
        .map_err(|error| ApiError::Conflict(error.to_string()))?;
    let grant = &signed_grant.grant;
    grant
        .validate_claim(
            now,
            tenant_id,
            handoff.continuity_id,
            handoff.expected_epoch,
            handoff.destination_runtime_id,
            GrantAction::Accept,
        )
        .map_err(|error| ApiError::Conflict(error.to_string()))?;
    let token = BASE64
        .decode(token)
        .map_err(|_| ApiError::InvalidArgument("grant token is not valid base64".into()))?;
    if token.len() != 32 {
        return Err(ApiError::InvalidArgument(
            "grant token must decode to 32 bytes".into(),
        ));
    }
    let nonce_sha256 = hex_sha256(&token);
    if grant.nonce_sha256 != nonce_sha256 {
        return Err(ApiError::Conflict(
            "grant token does not match signed grant".into(),
        ));
    }
    let stored = async {
        state
            .storage
            .continuity()?
            .get_continuation_grant(tenant_id, grant.id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuation grant"))?
    .ok_or_else(|| ApiError::NotFound("continuation grant".into()))?;
    if !same_grant_claim(&stored, grant) {
        return Err(ApiError::Conflict(
            "presented grant does not match the retained authorization".into(),
        ));
    }
    match stored.state {
        ContinuationGrantState::Active => {
            let consumed = async {
                state
                    .storage
                    .continuity()?
                    .consume_continuation_grant(tenant_id, grant.id, &nonce_sha256, now)
                    .await
            }
            .await
            .map_err(|error| ApiError::from_storage(error, "continuation grant"))?;
            if !consumed {
                return Err(ApiError::Conflict(
                    "continuation grant changed concurrently".into(),
                ));
            }
        }
        ContinuationGrantState::Consumed => {
            // A retry carrying the same signed grant and bearer token may
            // finish a claim interrupted after the one-time consume CAS.
        }
        ContinuationGrantState::Revoked => {
            return Err(ApiError::Conflict("continuation grant is revoked".into()));
        }
    }
    Ok(())
}

async fn replay_external_accept(
    state: &AppState,
    tenant_id: &TenantId,
    handoff: ExecutionHandoff,
    execution: ContinuityExecution,
    capsule_id: CapsuleId,
    destination_instance_id: InstanceId,
) -> Result<Json<AcceptHandoffResponse>, ApiError> {
    let import_matches = async {
        state
            .storage
            .continuity()?
            .is_capsule_import_instance(
                tenant_id,
                capsule_id,
                handoff.destination_runtime_id,
                destination_instance_id,
            )
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "external capsule import"))?;
    if execution.owner_runtime_id == handoff.destination_runtime_id
        && execution.current_instance_id == destination_instance_id
        && import_matches
    {
        return Ok(Json(AcceptHandoffResponse { handoff, execution }));
    }
    Err(ApiError::Conflict(
        "external handoff is already owned by another destination instance".into(),
    ))
}

async fn validate_external_capsule(
    state: &AppState,
    tenant_id: &TenantId,
    handoff: &ExecutionHandoff,
    capsule_id: CapsuleId,
    now: chrono::DateTime<Utc>,
) -> Result<(), ApiError> {
    let manifest = async {
        state
            .storage
            .continuity()?
            .get_capsule_manifest(tenant_id, capsule_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "capsule manifest"))?
    .ok_or_else(|| ApiError::NotFound("capsule manifest".into()))?;
    if manifest.expires_at <= now
        || manifest.continuity_id != handoff.continuity_id
        || manifest.allowed_destination_runtime_id != Some(handoff.destination_runtime_id)
    {
        return Err(ApiError::Conflict(
            "capsule is expired or not bound to the external destination".into(),
        ));
    }
    Ok(())
}

pub(super) async fn accept_external_handoff(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<HandoffId>,
    Json(body): Json<AcceptExternalHandoffRequest>,
) -> Result<Json<AcceptHandoffResponse>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let handoff = state
        .continuity_store("handoff")?
        .get_handoff(&tenant_id, id)
        .await
        .map_err(|error| ApiError::from_storage(error, "handoff"))?
        .ok_or_else(|| ApiError::NotFound(format!("handoff {id}")))?;
    let execution = state
        .continuity_store("continuity execution")?
        .get_continuity_execution(&tenant_id, handoff.continuity_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
        .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;

    if handoff.capsule_id != Some(body.capsule_id) {
        return Err(ApiError::Conflict(
            "external acceptance requires the exported capsule bound to this handoff".into(),
        ));
    }
    if matches!(
        handoff.state,
        HandoffState::Accepted | HandoffState::Resumed
    ) {
        return replay_external_accept(
            &state,
            &tenant_id,
            handoff,
            execution,
            body.capsule_id,
            body.destination_instance_id,
        )
        .await;
    }
    if handoff.state != HandoffState::Exported {
        return Err(ApiError::Conflict(
            "external acceptance requires an exported handoff".into(),
        ));
    }
    let now = Utc::now();
    validate_external_capsule(&state, &tenant_id, &handoff, body.capsule_id, now).await?;
    authorize_external_accept(
        &state,
        &tenant_id,
        &handoff,
        &body.signed_grant,
        &body.token,
        now,
    )
    .await?;
    let bound_instance = state
        .continuity_store("external capsule import")?
        .record_external_capsule_import(
            &tenant_id,
            body.capsule_id,
            handoff.destination_runtime_id,
            body.destination_instance_id,
            now,
        )
        .await
        .map_err(|error| ApiError::from_storage(error, "external capsule import"))?;
    if bound_instance != body.destination_instance_id {
        return Err(ApiError::Conflict(
            "capsule is already bound to another external instance".into(),
        ));
    }

    let mut accepted_handoff = handoff.clone();
    accepted_handoff.state = HandoffState::Accepted;
    accepted_handoff.version = handoff.version.saturating_add(1);
    accepted_handoff.updated_at = now;
    let mut accepted_execution = execution.clone();
    accepted_execution.current_instance_id = body.destination_instance_id;
    accepted_execution.owner_runtime_id = handoff.destination_runtime_id;
    accepted_execution.epoch = execution
        .epoch
        .checked_next()
        .map_err(|error| ApiError::Conflict(error.to_string()))?;
    accepted_execution.state = OwnershipState::Owned;
    accepted_execution.updated_at = now;
    orch8_engine::continuity::accept_handoff(
        state.storage.as_ref(),
        &handoff,
        &accepted_handoff,
        &execution,
        &accepted_execution,
    )
    .await
    .map_err(|error| ApiError::Conflict(error.to_string()))?;
    append_provenance_boundary(
        &state,
        &accepted_execution,
        "external_runtime_claimed",
        "external destination runtime claimed ownership",
        &accepted_handoff,
    )
    .await?;
    Ok(Json(AcceptHandoffResponse {
        handoff: accepted_handoff,
        execution: accepted_execution,
    }))
}

pub(super) async fn accept_handoff(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<HandoffId>,
    Json(body): Json<AcceptHandoffRequest>,
) -> Result<Json<AcceptHandoffResponse>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let handoff = async {
        state
            .storage
            .continuity()?
            .get_handoff(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoff"))?
    .ok_or_else(|| ApiError::NotFound(format!("handoff {id}")))?;
    let destination = state
        .storage
        .get_instance(body.destination_instance_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "destination instance"))?
        .ok_or_else(|| ApiError::NotFound("destination instance".into()))?;
    if destination.tenant_id != tenant_id
        || destination.state != orch8_types::instance::InstanceState::Paused
    {
        return Err(ApiError::Conflict(
            "destination instance must be tenant-owned and paused".into(),
        ));
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, handoff.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    let mut accepted_handoff = handoff.clone();
    accepted_handoff.state = HandoffState::Accepted;
    accepted_handoff.version = handoff.version.saturating_add(1);
    accepted_handoff.updated_at = Utc::now();
    let mut accepted_execution = execution.clone();
    accepted_execution.current_instance_id = destination.id;
    accepted_execution.owner_runtime_id = handoff.destination_runtime_id;
    accepted_execution.epoch = execution
        .epoch
        .checked_next()
        .map_err(|error| ApiError::Conflict(error.to_string()))?;
    accepted_execution.state = OwnershipState::Owned;
    accepted_execution.updated_at = accepted_handoff.updated_at;
    orch8_engine::continuity::accept_handoff(
        state.storage.as_ref(),
        &handoff,
        &accepted_handoff,
        &execution,
        &accepted_execution,
    )
    .await
    .map_err(|error| ApiError::Conflict(error.to_string()))?;
    append_provenance_boundary(
        &state,
        &accepted_execution,
        "runtime_claimed",
        "destination runtime claimed ownership",
        &accepted_handoff,
    )
    .await?;
    Ok(Json(AcceptHandoffResponse {
        handoff: accepted_handoff,
        execution: accepted_execution,
    }))
}

async fn transition_handoff_action(
    state: &AppState,
    tenant_id: &TenantId,
    id: HandoffId,
    expected: HandoffState,
    next: HandoffState,
) -> Result<ExecutionHandoff, ApiError> {
    let current = async { state.storage.continuity()?.get_handoff(tenant_id, id).await }
        .await
        .map_err(|error| ApiError::from_storage(error, "handoff"))?
        .ok_or_else(|| ApiError::NotFound(format!("handoff {id}")))?;
    if current.state != expected || !current.state.can_transition_to(next) {
        return Err(ApiError::Conflict(format!(
            "handoff must be {expected:?} before transition to {next:?}"
        )));
    }
    let mut updated = current.clone();
    updated.state = next;
    updated.version = current.version.saturating_add(1);
    updated.updated_at = Utc::now();
    if !async {
        state
            .storage
            .continuity()?
            .cas_handoff(tenant_id, id, expected, current.version, &updated)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoff"))?
    {
        return Err(ApiError::Conflict("handoff changed concurrently".into()));
    }
    Ok(updated)
}

pub(super) async fn reject_handoff(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<HandoffId>,
    Json(body): Json<HandoffActionRequest>,
) -> Result<Json<ExecutionHandoff>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    transition_handoff_action(
        &state,
        &tenant_id,
        id,
        HandoffState::Requested,
        HandoffState::Rejected,
    )
    .await
    .map(Json)
}

pub(super) async fn revoke_handoff(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<HandoffId>,
    Json(body): Json<HandoffActionRequest>,
) -> Result<Json<ExecutionHandoff>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    transition_handoff_action(
        &state,
        &tenant_id,
        id,
        HandoffState::Exported,
        HandoffState::Revoked,
    )
    .await
    .map(Json)
}

pub(super) async fn resume_handoff(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<HandoffId>,
    Json(body): Json<HandoffActionRequest>,
) -> Result<Json<ExecutionHandoff>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let handoff = async {
        state
            .storage
            .continuity()?
            .get_handoff(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoff"))?
    .ok_or_else(|| ApiError::NotFound(format!("handoff {id}")))?;
    if handoff.state != HandoffState::Accepted {
        return Err(ApiError::Conflict(
            "handoff must be accepted before resume".into(),
        ));
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, handoff.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    if execution.owner_runtime_id != handoff.destination_runtime_id {
        return Err(ApiError::Conflict(
            "destination runtime does not own the accepted epoch".into(),
        ));
    }
    let mut resumed = handoff.clone();
    resumed.state = HandoffState::Resumed;
    resumed.version = handoff.version.saturating_add(1);
    resumed.updated_at = Utc::now();
    orch8_engine::continuity::resume_handoff(
        state.storage.as_ref(),
        &handoff,
        &resumed,
        execution.current_instance_id,
    )
    .await
    .map_err(|error| ApiError::Conflict(error.to_string()))?;
    append_provenance_boundary(
        &state,
        &execution,
        "execution_resumed",
        "destination execution resumed",
        &resumed,
    )
    .await?;
    Ok(Json(resumed))
}

#[derive(Debug, Deserialize)]
pub(super) struct ResumeExternalHandoffRequest {
    tenant_id: TenantId,
    destination_instance_id: InstanceId,
}

pub(super) async fn resume_external_handoff(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<HandoffId>,
    Json(body): Json<ResumeExternalHandoffRequest>,
) -> Result<Json<ExecutionHandoff>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let handoff = async {
        state
            .storage
            .continuity()?
            .get_handoff(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoff"))?
    .ok_or_else(|| ApiError::NotFound(format!("handoff {id}")))?;
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, handoff.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    let capsule_id = handoff
        .capsule_id
        .ok_or_else(|| ApiError::Conflict("handoff has no capsule".into()))?;
    let import_matches = async {
        state
            .storage
            .continuity()?
            .is_capsule_import_instance(
                &tenant_id,
                capsule_id,
                handoff.destination_runtime_id,
                body.destination_instance_id,
            )
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "external capsule import"))?;
    if execution.owner_runtime_id != handoff.destination_runtime_id
        || execution.current_instance_id != body.destination_instance_id
        || !import_matches
    {
        return Err(ApiError::Conflict(
            "external runtime does not own the accepted destination instance".into(),
        ));
    }
    if handoff.state == HandoffState::Resumed {
        return Ok(Json(handoff));
    }
    if handoff.state != HandoffState::Accepted {
        return Err(ApiError::Conflict(
            "external handoff must be accepted before resume".into(),
        ));
    }
    let mut resumed = handoff.clone();
    resumed.state = HandoffState::Resumed;
    resumed.version = handoff.version.saturating_add(1);
    resumed.updated_at = Utc::now();
    if !async {
        state
            .storage
            .continuity()?
            .cas_handoff(
                &tenant_id,
                id,
                HandoffState::Accepted,
                handoff.version,
                &resumed,
            )
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "handoff"))?
    {
        return Err(ApiError::Conflict("handoff changed concurrently".into()));
    }
    append_provenance_boundary(
        &state,
        &execution,
        "external_execution_resumed",
        "external destination runtime resumed execution",
        &resumed,
    )
    .await?;
    Ok(Json(resumed))
}
