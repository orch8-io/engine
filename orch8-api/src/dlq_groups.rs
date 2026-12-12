//! DLQ root-cause fingerprinting and guided recovery.
//!
//! `GET /instances/dlq/groups` groups failed instances by a stable,
//! explainable failure fingerprint (computed lazily from the recorded
//! error outputs — the roadmap's lazy backfill). `POST
//! /instances/dlq/groups/{fingerprint}/retry` implements the guided
//! recovery flow: retry one representative sample first; bulk retry is
//! unlocked only by a verified successful sample or an explicit
//! `force: true` override, and is always bounded and audited.

use std::collections::{BTreeMap, HashMap};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::Deserialize;
use uuid::Uuid;

use orch8_types::continuity_advanced::{
    ExtractedTestFixture, FaultInjection, FaultKind, FaultPoint, GeneratedScenario, IncidentCaseId,
};
use orch8_types::dlq::{
    DlqGroup, DlqGroupRetryRequest, DlqGroupRetryResponse, DlqIncidentReproduction, DlqRetryMode,
    ReproductionStatus,
};
use orch8_types::failure::{
    ErrorClass, FailureEnvelope, FingerprintScope, envelope_from_message, fingerprint,
};
use orch8_types::filter::{InstanceFilter, Pagination};
use orch8_types::ids::{InstanceId, SequenceId, TenantId};
use orch8_types::instance::{InstanceState, TaskInstance};
use orch8_types::redaction::RedactionPolicy;
use orch8_types::sequence::SequenceDefinition;
use orch8_types::worker::{WorkerTask, WorkerTaskState};
use orch8_types::worker_filter::WorkerTaskFilter;

use crate::AppState;
use crate::error::ApiError;

/// Newest failed instances scanned per grouping request.
const GROUP_SCAN_LIMIT: u32 = 500;
/// Sample instance ids kept per group.
const SAMPLES_PER_GROUP: usize = 10;
const EXECUTION_SCAN_HEADER: &str = "x-orch8-dlq-execution-scan";
const REPRODUCTION_LOOKUP_HEADER: &str = "x-orch8-dlq-reproduction-lookup";
const REPRODUCTION_PAGE_HEADER: &str = "x-orch8-dlq-reproduction-page";
const REPRODUCTION_NEXT_HEADER: &str = "x-orch8-dlq-reproduction-next";
const REPRODUCTION_PAGE_SIZE: u32 = 100;
/// Bulk retry bounds.
const BULK_DEFAULT_LIMIT: u32 = 100;
const BULK_MAX_LIMIT: u32 = 500;
/// Metadata key marking a sample retry (bulk verification reads it).
const SAMPLE_MARKER_KEY: &str = "dlq_sample_retry";

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/instances/dlq/groups", get(list_groups))
        .route(
            "/instances/dlq/groups/{fingerprint}/retry",
            post(retry_group),
        )
        .route(
            "/instances/dlq/groups/{fingerprint}/reproductions",
            get(list_reproductions).post(reproduce_group),
        )
}

#[derive(Deserialize)]
#[allow(clippy::struct_field_names)] // field names follow the documented HTTP query
pub(crate) struct GroupsQuery {
    #[serde(default, rename = "tenant_id")]
    tenant: Option<String>,
    #[serde(default, rename = "sequence_id")]
    sequence: Option<Uuid>,
    #[serde(rename = "execution_id")]
    execution: Option<Uuid>,
}

/// The failure evidence extracted for one failed instance.
struct InstanceFailure {
    instance: TaskInstance,
    envelope: FailureEnvelope,
    scope: FingerprintScope,
}

#[utoipa::path(get, path = "/instances/dlq/groups", tag = "instances",
    params(
        ("tenant_id" = Option<String>, Query, description = "Filter by tenant"),
        ("sequence_id" = Option<Uuid>, Query, description = "Filter by sequence"),
        ("execution_id" = Option<Uuid>, Query, description = "Find this execution in the bounded failure scan without changing the returned groups"),
    ),
    responses((status = 200, description = "Failed instances grouped by root-cause fingerprint,
        ordered by affected count then recency", body = Vec<DlqGroup>,
        headers(("x-orch8-dlq-execution-scan" = String, description = "When execution_id is present: UUID followed by a colon and the matching fingerprint, or a hyphen if absent from the scan."))))
)]
pub(crate) async fn list_groups(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(q): Query<GroupsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let scoped = crate::auth::scoped_tenant_id(&tenant_ctx, q.tenant.as_deref());
    let failures = collect_failures(&state, scoped.as_ref(), q.sequence).await?;
    let mut headers = HeaderMap::new();
    if let Some(id) = q.execution {
        let matched = failures
            .iter()
            .find(|failure| failure.instance.id.as_uuid() == &id)
            .map(|failure| fingerprint(&failure.scope, &failure.envelope).hash);
        let receipt = format!("{id}:{}", matched.as_deref().unwrap_or("-"));
        headers.insert(
            EXECUTION_SCAN_HEADER,
            HeaderValue::from_str(&receipt).expect("UUID and hexadecimal fingerprint are ASCII"),
        );
    }
    Ok((headers, Json(build_groups(failures))))
}

#[derive(Debug, Deserialize)]
struct ReproduceGroupRequest {
    tenant_id: TenantId,
    #[serde(default)]
    allowlisted_fields: Vec<String>,
    #[serde(default = "default_reproduction_scenarios")]
    max_scenarios: usize,
    #[serde(default)]
    seed: u64,
}

const fn default_reproduction_scenarios() -> usize {
    32
}

#[derive(Debug, Deserialize)]
pub(crate) struct ReproductionsQuery {
    tenant_id: String,
    reproduction_id: Option<Uuid>,
    after: Option<Uuid>,
}

#[utoipa::path(get, path = "/instances/dlq/groups/{fingerprint}/reproductions", tag = "instances",
    params(
        ("fingerprint" = String, Path, description = "Exact 16-character DLQ fingerprint"),
        ("tenant_id" = String, Query, description = "Tenant that owns the evidence"),
        ("reproduction_id" = Option<Uuid>, Query, description = "Find one stored record by ID outside the recent history limit"),
        ("after" = Option<Uuid>, Query, description = "List records older than the last record of a previous page"),
    ),
    responses((status = 200, description = "Up to 100 saved records in descending creation order, or zero or one scoped record for an exact ID lookup",
        body = Vec<DlqIncidentReproduction>,
        headers(
            ("x-orch8-dlq-reproduction-lookup" = String, description = "The requested UUID when an exact lookup was performed"),
            ("x-orch8-dlq-reproduction-page" = String, description = "The requested after UUID, or start for the first page"),
            ("x-orch8-dlq-reproduction-next" = String, description = "The UUID to send as after when an older page exists")
        )))
)]
pub(crate) async fn list_reproductions(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(fingerprint_hash): Path<String>,
    Query(query): Query<ReproductionsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    validate_fingerprint(&fingerprint_hash)?;
    let tenant_id = TenantId::new(&query.tenant_id).map_err(ApiError::InvalidArgument)?;
    crate::auth::enforce_tenant_access(&tenant_ctx, &tenant_id, "incident reproduction")?;
    if query.after.is_some() && query.reproduction_id.is_some() {
        return Err(ApiError::InvalidArgument(
            "Select a record ID or a history cursor.".into(),
        ));
    }
    let mut headers = HeaderMap::new();
    let storage_error = |error| ApiError::from_storage(error, "incident reproductions");
    let records = if let Some(id) = query.reproduction_id {
        headers.insert(
            REPRODUCTION_LOOKUP_HEADER,
            HeaderValue::from_str(&id.to_string()).expect("UUID is ASCII"),
        );
        async {
            state
                .storage
                .continuity()?
                .get_incident_reproduction(
                    &tenant_id,
                    &fingerprint_hash,
                    IncidentCaseId::from_uuid(id),
                )
                .await
        }
        .await
        .map_err(storage_error)?
        .into_iter()
        .collect()
    } else {
        let lookahead = REPRODUCTION_PAGE_SIZE + 1;
        let mut page = if let Some(after) = query.after {
            let after = IncidentCaseId::from_uuid(after);
            if async {
                state
                    .storage
                    .continuity()?
                    .get_incident_reproduction(&tenant_id, &fingerprint_hash, after)
                    .await
            }
            .await
            .map_err(storage_error)?
            .is_none()
            {
                return Err(ApiError::NotFound("incident reproduction cursor".into()));
            }
            async {
                state
                    .storage
                    .continuity()?
                    .list_incident_reproductions_after(
                        &tenant_id,
                        &fingerprint_hash,
                        after,
                        lookahead,
                    )
                    .await
            }
            .await
        } else {
            async {
                state
                    .storage
                    .continuity()?
                    .list_incident_reproductions(&tenant_id, &fingerprint_hash, lookahead)
                    .await
            }
            .await
        }
        .map_err(storage_error)?;
        let cursor = query
            .after
            .map_or_else(|| "start".into(), |id| id.to_string());
        headers.insert(
            REPRODUCTION_PAGE_HEADER,
            HeaderValue::from_str(&cursor).expect("Cursor is ASCII"),
        );
        if page.len() > REPRODUCTION_PAGE_SIZE as usize {
            page.truncate(REPRODUCTION_PAGE_SIZE as usize);
            let next = page.last().expect("Found an older page").id.to_string();
            headers.insert(
                REPRODUCTION_NEXT_HEADER,
                HeaderValue::from_str(&next).expect("UUID is ASCII"),
            );
        }
        page
    };
    Ok((headers, Json(records)))
}

async fn reproduce_group(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(fingerprint_hash): Path<String>,
    Json(request): Json<ReproduceGroupRequest>,
) -> Result<impl IntoResponse, ApiError> {
    validate_fingerprint(&fingerprint_hash)?;
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &request.tenant_id)?;
    if request.allowlisted_fields.len() > 256 || !(1..=64).contains(&request.max_scenarios) {
        return Err(ApiError::InvalidArgument(
            "reproduction requires 1..=64 scenarios and at most 256 allowlisted fields".into(),
        ));
    }
    let failures = collect_failures(&state, Some(&tenant_id), None).await?;
    let source = failures
        .iter()
        .filter(|failure| fingerprint(&failure.scope, &failure.envelope).hash == fingerprint_hash)
        .max_by_key(|failure| failure.instance.updated_at)
        .ok_or_else(|| ApiError::NotFound("DLQ fingerprint".into()))?;

    let (fixture, mut missing_evidence) =
        extract_reproduction_fixture(&state, &tenant_id, source, request.allowlisted_fields)
            .await?;
    let target_fault = fault_for_failure(source.envelope.error_class);
    let (scenario, attempts) = derive_reproduction_scenario(
        source,
        fixture.as_ref(),
        target_fault.as_ref(),
        request.max_scenarios,
        request.seed,
    );
    let status = if fixture.as_ref().is_none_or(|fixture| !fixture.complete) {
        ReproductionStatus::InsufficientEvidence
    } else if scenario.is_some() {
        ReproductionStatus::Reproduced
    } else {
        ReproductionStatus::NotReproduced
    };
    if target_fault.is_none() && status != ReproductionStatus::InsufficientEvidence {
        missing_evidence.push("supported_fault_profile".into());
    } else if scenario.is_none() && status == ReproductionStatus::NotReproduced {
        missing_evidence.push("matching_failure_schedule".into());
    }
    missing_evidence.sort();
    missing_evidence.dedup();
    let reproduction = DlqIncidentReproduction {
        id: IncidentCaseId::new(),
        tenant_id,
        fingerprint: fingerprint_hash,
        source_instance_id: source.instance.id,
        stable_failure_code: source.envelope.error_code.clone(),
        status,
        scenario,
        fixture,
        missing_evidence,
        attempts,
        suggested_remediation: remediation_for_failure(&source.envelope),
        created_at: Utc::now(),
    };
    async {
        state
            .storage
            .continuity()?
            .save_incident_reproduction(&reproduction)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "incident reproduction"))?;
    Ok((StatusCode::CREATED, Json(reproduction)))
}

fn derive_reproduction_scenario(
    source: &InstanceFailure,
    fixture: Option<&ExtractedTestFixture>,
    target_fault: Option<&FaultInjection>,
    max_scenarios: usize,
    seed: u64,
) -> (Option<GeneratedScenario>, u32) {
    let Some(fault) = target_fault.filter(|_| fixture.is_some_and(|fixture| fixture.complete))
    else {
        return (None, 0);
    };
    let events = [
        source.envelope.block_id.clone(),
        source.envelope.handler.clone(),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    let Some(candidate) = orch8_engine::continuity_advanced::generate_scenarios(
        &events,
        std::slice::from_ref(fault),
        max_scenarios,
        seed,
    )
    .ok()
    .and_then(|candidates| candidates.into_iter().next()) else {
        return (None, 0);
    };
    let minimized =
        orch8_engine::continuity_advanced::minimize_reproducing_scenario(candidate, |candidate| {
            candidate.faults.iter().any(|item| {
                item.kind == fault.kind
                    && fault_reproduces_code(item.kind, &source.envelope.error_code)
            })
        });
    (minimized.scenario, minimized.attempts)
}

async fn extract_reproduction_fixture(
    state: &AppState,
    tenant_id: &TenantId,
    source: &InstanceFailure,
    allowlisted_fields: Vec<String>,
) -> Result<(Option<ExtractedTestFixture>, Vec<String>), ApiError> {
    let Some(execution) = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution_by_instance(tenant_id, source.instance.id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    else {
        return Ok((None, vec!["continuity_execution".into()]));
    };
    let Some(checkpoint_id) = crate::continuity::latest_continuity_checkpoint_id(
        state,
        tenant_id,
        execution.continuity_id,
    )
    .await?
    else {
        return Ok((None, vec!["continuity_checkpoint".into()]));
    };
    let fixture = crate::continuity::extract_test_fixture_data(
        state,
        tenant_id,
        execution.continuity_id,
        checkpoint_id,
        allowlisted_fields,
    )
    .await?;
    let missing = fixture.missing_evidence.clone();
    Ok((Some(fixture), missing))
}

fn fault_for_failure(class: ErrorClass) -> Option<FaultInjection> {
    let (point, kind) = match class {
        ErrorClass::Worker => (FaultPoint::Dispatch, FaultKind::WorkerDeath),
        ErrorClass::Credential => (FaultPoint::ExternalCall, FaultKind::ExpiredGrant),
        ErrorClass::Policy => (FaultPoint::Approval, FaultKind::DelayedApproval),
        ErrorClass::ExternalDependency => (FaultPoint::ExternalCall, FaultKind::ProviderOutage),
        ErrorClass::Timeout => (FaultPoint::StorageBeforeWrite, FaultKind::DatabaseTimeout),
        ErrorClass::Cancelled => (FaultPoint::DeviceSync, FaultKind::OfflineDevice),
        ErrorClass::Internal => (FaultPoint::OwnershipClaim, FaultKind::StaleOwner),
        ErrorClass::Application | ErrorClass::Configuration => return None,
    };
    Some(FaultInjection {
        point,
        kind,
        occurrence: 1,
    })
}

fn fault_reproduces_code(kind: FaultKind, code: &str) -> bool {
    match kind {
        FaultKind::WorkerDeath => code == "NO_WORKER",
        FaultKind::DatabaseTimeout | FaultKind::DelayedApproval => code == "TIMEOUT",
        FaultKind::DuplicateDelivery | FaultKind::StaleOwner => {
            matches!(code, "CONFLICT" | "INVARIANT_VIOLATION")
        }
        FaultKind::OfflineDevice => code == "CANCELLED",
        FaultKind::CorruptCapsule => code == "CAPSULE_INVALID",
        FaultKind::ExpiredGrant => code == "CREDENTIAL",
        FaultKind::ProviderOutage => matches!(code, "TRANSPORT" | "HTTP_STATUS" | "TIMEOUT"),
    }
}

fn remediation_for_failure(envelope: &FailureEnvelope) -> Vec<String> {
    vec![
        match envelope.error_class {
            ErrorClass::Worker => "verify worker compatibility and lease health",
            ErrorClass::Credential => "rotate or restore the referenced credential",
            ErrorClass::Policy => "review the denying policy evidence before retry",
            ErrorClass::ExternalDependency | ErrorClass::Timeout => {
                "verify provider health and idempotency before retry"
            }
            ErrorClass::Cancelled => "confirm cancellation intent before rescheduling",
            ErrorClass::Internal => {
                "retain the minimized fixture and escalate the invariant failure"
            }
            ErrorClass::Application => "fix the application handler using the sanitized fixture",
            ErrorClass::Configuration => "correct configuration and run the attached contract",
        }
        .into(),
    ]
}

fn validate_fingerprint(value: &str) -> Result<(), ApiError> {
    if value.len() == 16 && value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        Ok(())
    } else {
        Err(ApiError::InvalidArgument(
            "fingerprint must be a 16-character hexadecimal identifier".into(),
        ))
    }
}

/// Fetch the newest failed instances and derive a failure envelope for
/// each from its recorded error/retry outputs.
async fn collect_failures(
    state: &AppState,
    tenant: Option<&TenantId>,
    sequence_id: Option<Uuid>,
) -> Result<Vec<InstanceFailure>, ApiError> {
    let filter = InstanceFilter {
        sub_tenant: None,
        tenant_id: tenant.cloned(),
        namespace: None,
        sequence_id: sequence_id.map(SequenceId::from_uuid),
        states: Some(vec![InstanceState::Failed]),
        metadata_filter: None,
        priority: None,
    };
    let pagination = Pagination {
        offset: 0,
        limit: GROUP_SCAN_LIMIT,
        sort_ascending: false,
    };
    let instances = state
        .storage
        .list_instances(&filter, &pagination)
        .await
        .map_err(|e| ApiError::from_storage(e, "instances"))?;

    // Batch-resolve sequence definitions for version + handler lookup.
    let mut seq_ids: Vec<SequenceId> = instances.iter().map(|i| i.sequence_id).collect();
    seq_ids.sort_by_key(|s| *s.as_uuid());
    seq_ids.dedup();
    let sequences: BTreeMap<Uuid, SequenceDefinition> = state
        .storage
        .get_sequences(&seq_ids)
        .await
        .map_err(|e| ApiError::from_storage(e, "sequences"))?
        .into_iter()
        .map(|s| (*s.id.as_uuid(), s))
        .collect();

    let worker_failures = state
        .storage
        .list_worker_tasks(
            &WorkerTaskFilter {
                tenant_id: tenant.cloned(),
                states: Some(vec![WorkerTaskState::Failed]),
                ..WorkerTaskFilter::default()
            },
            &Pagination {
                offset: 0,
                limit: GROUP_SCAN_LIMIT,
                sort_ascending: false,
            },
        )
        .await
        .map_err(|error| ApiError::from_storage(error, "worker tasks"))?
        .into_iter()
        .fold(
            HashMap::<InstanceId, WorkerTask>::new(),
            |mut tasks, task| {
                tasks.entry(task.instance_id).or_insert(task);
                tasks
            },
        );

    let mut failures = Vec::with_capacity(instances.len());
    for instance in instances {
        let seq = sequences.get(instance.sequence_id.as_uuid());
        let envelope =
            derive_envelope(state, &instance, seq, worker_failures.get(&instance.id)).await?;
        let scope = FingerprintScope {
            sequence_id: instance.sequence_id.as_uuid().to_string(),
            sequence_version: seq.map_or(0, |s| i64::from(s.version)),
        };
        failures.push(InstanceFailure {
            instance,
            envelope,
            scope,
        });
    }
    Ok(failures)
}

/// Derive the failure envelope for one failed instance from its recorded
/// outputs: the last `__error__` (permanent) row wins, then the last
/// `__retry__` marker; instances with no recorded error get an `unknown`
/// envelope so they still group (by sequence/version) instead of
/// disappearing.
pub(crate) async fn derive_envelope(
    state: &AppState,
    instance: &TaskInstance,
    seq: Option<&SequenceDefinition>,
    worker_failure: Option<&WorkerTask>,
) -> Result<FailureEnvelope, ApiError> {
    let outputs = state
        .storage
        .get_all_outputs(instance.id)
        .await
        .map_err(|e| ApiError::from_storage(e, "block_outputs"))?;

    let mut best: Option<(bool, String, String)> = None; // (is_error_row, block, message)
    for o in &outputs {
        let (is_error, message) = match o.output_ref.as_deref() {
            Some("__error__") => (
                true,
                o.output
                    .get("message")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("unknown error")
                    .to_string(),
            ),
            Some("__retry__") => (
                false,
                o.output
                    .get("error")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("unknown error")
                    .to_string(),
            ),
            _ => continue,
        };
        // Later rows win within the same kind; __error__ always beats
        // __retry__.
        let replace = match &best {
            None => true,
            Some((best_is_error, ..)) => is_error || !best_is_error,
        };
        if replace {
            best = Some((is_error, o.block_id.as_str().to_string(), message));
        }
    }

    let (block_id, message, worker_handler) = match best {
        Some((_, block, message)) => (Some(block), message, None),
        None => worker_failure.map_or_else(
            || {
                (
                    None,
                    "instance failed with no recorded step error".to_string(),
                    None,
                )
            },
            |task| {
                (
                    Some(task.block_id.as_str().to_owned()),
                    task.error_message
                        .clone()
                        .unwrap_or_else(|| "worker task failed without an error message".into()),
                    Some(task.handler_name.clone()),
                )
            },
        ),
    };

    let mut envelope = envelope_from_message(&message, false, instance.updated_at);
    if let Some(block) = &block_id {
        envelope = envelope.with_block(block.clone());
        if let Some(handler) = worker_handler {
            envelope = envelope.with_handler(handler);
        } else if let Some(seq) = seq
            && let Some(step) =
                crate::approvals::find_step_by_id(seq, &orch8_types::ids::BlockId::new(block))
        {
            envelope = envelope.with_handler(step.handler.clone());
        }
    }
    Ok(envelope)
}

/// Group derived failures by fingerprint, ordered by count then recency.
fn build_groups(failures: Vec<InstanceFailure>) -> Vec<DlqGroup> {
    let redaction = RedactionPolicy::default();
    let mut groups: BTreeMap<String, DlqGroup> = BTreeMap::new();

    for f in failures {
        let fp = fingerprint(&f.scope, &f.envelope);
        let failed_at = f.instance.updated_at;
        let entry = groups.entry(fp.hash.clone()).or_insert_with(|| DlqGroup {
            fingerprint: fp.hash.clone(),
            components: fp.components.clone(),
            error_class: f.envelope.error_class,
            error_code: f.envelope.error_code.clone(),
            sample_message: redaction.safe_excerpt(&f.envelope.message),
            count: 0,
            first_occurrence: failed_at,
            last_occurrence: failed_at,
            sequences: Vec::new(),
            blocks: Vec::new(),
            handlers: Vec::new(),
            sample_instance_ids: Vec::new(),
        });
        entry.count += 1;
        entry.first_occurrence = entry.first_occurrence.min(failed_at);
        entry.last_occurrence = entry.last_occurrence.max(failed_at);
        if entry.sample_instance_ids.len() < SAMPLES_PER_GROUP {
            entry.sample_instance_ids.push(f.instance.id.into_uuid());
        }
        push_bounded(&mut entry.blocks, f.envelope.block_id.clone());
        push_bounded(&mut entry.handlers, f.envelope.handler.clone());
        push_bounded(&mut entry.sequences, Some(f.scope.sequence_id.clone()));
    }

    let mut out: Vec<DlqGroup> = groups.into_values().collect();
    out.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then(b.last_occurrence.cmp(&a.last_occurrence))
    });
    out
}

fn push_bounded(list: &mut Vec<String>, value: Option<String>) {
    const MAX: usize = 10;
    if let Some(v) = value
        && !list.contains(&v)
        && list.len() < MAX
    {
        list.push(v);
    }
}

#[utoipa::path(post, path = "/instances/dlq/groups/{fingerprint}/retry", tag = "instances",
    params(("fingerprint" = String, Path, description = "Group fingerprint hash")),
    request_body = DlqGroupRetryRequest,
    responses(
        (status = 200, description = "Retry outcome", body = DlqGroupRetryResponse),
        (status = 404, description = "No failed instances match this fingerprint"),
        (status = 409, description = "Bulk retry not unlocked: no verified sample and no force"),
    )
)]
pub(crate) async fn retry_group(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(fingerprint_hash): Path<String>,
    Json(req): Json<DlqGroupRetryRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let scoped = crate::auth::scoped_tenant_id(&tenant_ctx, None);
    // Recompute membership server-side — the client-supplied hash only
    // selects the group, never the instances.
    let failures = collect_failures(&state, scoped.as_ref(), None).await?;
    let members: Vec<&InstanceFailure> = failures
        .iter()
        .filter(|f| fingerprint(&f.scope, &f.envelope).hash == fingerprint_hash)
        .collect();
    if members.is_empty() {
        return Err(ApiError::NotFound(format!(
            "no failed instances with fingerprint {fingerprint_hash}"
        )));
    }

    match req.mode {
        DlqRetryMode::Sample => {
            // Newest member is the representative.
            let sample = members
                .iter()
                .max_by_key(|f| f.instance.updated_at)
                .expect("non-empty");
            let id = sample.instance.id;
            // Mark before retrying so bulk verification can later prove
            // this instance belonged to this group.
            state
                .storage
                .merge_instance_metadata(
                    id,
                    &serde_json::json!({
                        SAMPLE_MARKER_KEY: {
                            "fingerprint": fingerprint_hash,
                            "at": Utc::now().to_rfc3339(),
                        }
                    }),
                )
                .await
                .map_err(|e| ApiError::from_storage(e, "instance"))?;
            retry_one(&state, id).await?;
            Ok((
                StatusCode::OK,
                Json(DlqGroupRetryResponse {
                    fingerprint: fingerprint_hash,
                    mode: DlqRetryMode::Sample,
                    retried: vec![id.into_uuid()],
                    skipped: 0,
                }),
            ))
        }
        DlqRetryMode::Bulk => {
            if !req.force {
                verify_sample(&state, &fingerprint_hash, req.sample_verified_instance_id).await?;
            }
            let limit = req.limit.unwrap_or(BULK_DEFAULT_LIMIT).min(BULK_MAX_LIMIT) as usize;
            let mut retried = Vec::new();
            let mut skipped = 0u64;
            for member in members.iter().take(limit) {
                // Idempotency: an instance retried by a concurrent call is
                // no longer Failed and is skipped, not errored.
                match retry_one(&state, member.instance.id).await {
                    Ok(()) => retried.push(member.instance.id.into_uuid()),
                    Err(ApiError::InvalidArgument(_) | ApiError::NotFound(_)) => skipped += 1,
                    Err(e) => return Err(e),
                }
            }
            Ok((
                StatusCode::OK,
                Json(DlqGroupRetryResponse {
                    fingerprint: fingerprint_hash,
                    mode: DlqRetryMode::Bulk,
                    retried,
                    skipped,
                }),
            ))
        }
    }
}

/// Bulk unlock check: the referenced instance must carry this group's
/// sample marker and have actually completed.
async fn verify_sample(
    state: &AppState,
    fingerprint_hash: &str,
    sample_id: Option<Uuid>,
) -> Result<(), ApiError> {
    let Some(sample_id) = sample_id else {
        return Err(ApiError::Conflict(
            "bulk retry requires a successful sample retry \
             (sample_verified_instance_id) or force=true"
                .into(),
        ));
    };
    let sample = state
        .storage
        .get_instance(InstanceId::from_uuid(sample_id))
        .await
        .map_err(|e| ApiError::from_storage(e, "instance"))?
        .ok_or_else(|| ApiError::NotFound(format!("sample instance {sample_id}")))?;
    let marker_matches = sample
        .metadata
        .get(SAMPLE_MARKER_KEY)
        .and_then(|m| m.get("fingerprint"))
        .and_then(serde_json::Value::as_str)
        == Some(fingerprint_hash);
    if !marker_matches {
        return Err(ApiError::Conflict(format!(
            "instance {sample_id} was not sample-retried for this group"
        )));
    }
    if sample.state != InstanceState::Completed {
        return Err(ApiError::Conflict(format!(
            "sample instance {sample_id} is '{}' — bulk retry unlocks only after \
             the sample completes (or pass force=true)",
            sample.state
        )));
    }
    Ok(())
}

/// Retry one failed instance with the same semantics as
/// `POST /instances/{id}/retry`: wipe the stale tree and sentinel
/// outputs, then reschedule.
async fn retry_one(state: &AppState, id: InstanceId) -> Result<(), ApiError> {
    match orch8_storage::lifecycle::retry_failed_instance(state.storage.as_ref(), id)
        .await
        .map_err(|e| ApiError::from_storage(e, "instance"))?
    {
        orch8_storage::lifecycle::RetryOutcome::Retried => {
            orch8_engine::scheduler_wake::notify(&state.storage);
            Ok(())
        }
        _ => Err(ApiError::InvalidArgument(format!(
            "instance {id} is no longer failed"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fault_profiles_only_claim_compatible_stable_codes() {
        assert!(fault_reproduces_code(FaultKind::DatabaseTimeout, "TIMEOUT"));
        assert!(fault_reproduces_code(
            FaultKind::ProviderOutage,
            "TRANSPORT"
        ));
        assert!(!fault_reproduces_code(
            FaultKind::DelayedApproval,
            "BUDGET_EXCEEDED"
        ));
        assert!(fault_for_failure(ErrorClass::Configuration).is_none());
    }

    #[test]
    fn reproduction_fingerprints_are_strict_sha256_hex() {
        assert!(validate_fingerprint(&"a".repeat(16)).is_ok());
        assert!(validate_fingerprint("../../other-tenant").is_err());
    }
}
