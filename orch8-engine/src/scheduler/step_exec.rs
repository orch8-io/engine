//! Step execution fast-path and per-step pre-flight checks.
//!
//! These run when an instance only contains step blocks (no composites).
//! The evaluator handles the composite/tree path via a separate module.

use std::borrow::Cow;
use std::sync::Arc;

use chrono::{DateTime, Timelike, Utc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use orch8_storage::StorageBackend;
use orch8_types::clock::SharedClock;
use orch8_types::config::WebhookConfig;
use orch8_types::instance::InstanceState;

use crate::error::EngineError;
use crate::handlers::HandlerRegistry;
use crate::handlers::param_resolve::{
    IN_PROGRESS_SENTINEL, OutputsSnapshot, resolve_templates_in_params,
};

use super::{StepOutcome, wake_parent_if_child};

/// Marker key inside a `wait_for_input` gate-acceptance output payload
/// (`{"value": …, "_orch8_human_gate": true}`). Distinguishes a gate
/// acceptance from a real handler output: both are stored with
/// `output_ref: None`, but only the acceptance carries this key. Used by the
/// gate-durability recovery scan in [`check_human_input_at`] and by the
/// fast-path completed-set skip in `scheduler::process_instance_flat`.
pub(crate) const HUMAN_GATE_MARKER: &str = "_orch8_human_gate";

/// Check if a step's SLA deadline has been breached (fast path).
/// Delegates to the shared `handle_deadline_breach` with `from_state = Running`.
/// Returns `true` if the deadline was breached and the instance was failed.
pub(super) async fn check_step_deadline(
    storage: &Arc<dyn StorageBackend>,
    handlers: &HandlerRegistry,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    prev_output: Option<&orch8_types::output::BlockOutput>,
    clock: &SharedClock,
    claim_token: DateTime<Utc>,
) -> Result<bool, EngineError> {
    super::handle_deadline_breach(
        storage,
        handlers,
        instance,
        step_def,
        prev_output,
        super::DeadlineOrigin::Running(claim_token),
        clock,
        None,
    )
    .await
}

/// Budget enforcement pre-flight: pause the instance if any configured
/// budget limit is exceeded. Returns `true` if the instance was paused (the
/// caller must skip step execution for this tick).
///
/// Cost model: instances without a budget short-circuit with zero extra
/// queries; instances with only `max_steps` use the in-memory
/// `context.runtime.total_steps_executed` counter (still zero queries);
/// token limits cost one `usage_events` aggregate query.
///
/// On breach the instance is paused via the same `transition_instance`
/// pattern as `check_human_input` (CAS Running -> Paused) and the
/// machine-readable reason is merged into `metadata`:
/// `{"paused_reason": "budget_exceeded", "budget_breach": {...}}`.
/// Resume via the normal `Paused -> Scheduled` transition; see
/// [`orch8_types::instance::Budget`] for the one-more-tick v1 semantics.
pub(super) async fn check_budget(
    storage: &Arc<dyn StorageBackend>,
    instance: &orch8_types::instance::TaskInstance,
    claim_token: DateTime<Utc>,
) -> Result<bool, EngineError> {
    let Some(budget) = &instance.budget else {
        return Ok(false);
    };

    let steps = i64::from(instance.context.runtime.total_steps_executed);
    // Only pay for the usage_events aggregate when a token limit is set.
    let (input_tokens, output_tokens) = if budget.has_token_limits() {
        storage.query_instance_usage_totals(instance.id).await?
    } else {
        (0, 0)
    };

    let Some(breach) = budget.first_breach(input_tokens, output_tokens, steps) else {
        return Ok(false);
    };

    warn!(
        instance_id = %instance.id,
        limit = breach.limit,
        limit_value = breach.limit_value,
        actual = breach.actual,
        "instance exceeded budget, pausing"
    );

    let control = crate::control::ClaimedControl::new(storage.as_ref(), instance.id, claim_token);
    // Record the machine-readable reason BEFORE the state flip so an observer
    // who sees Paused is guaranteed to also see the breach metadata.
    crate::control::ExecutionControl::merge_instance_metadata(
        &control,
        instance.id,
        &serde_json::json!({
            "paused_reason": "budget_exceeded",
            "budget_breach": {
                "limit": breach.limit,
                "limit_value": breach.limit_value,
                "actual": breach.actual,
            },
        }),
    )
    .await?;

    crate::lifecycle::transition_claimed_instance(
        storage.as_ref(),
        instance.id,
        Some(&instance.tenant_id),
        claim_token,
        InstanceState::Running,
        InstanceState::Paused,
        None,
    )
    .await?;

    Ok(true) // Paused — skip step execution this tick.
}

/// Metadata key prefix recording the `fire_at` a delayed block was deferred
/// to. Once `clock.now() >= fire_at`, the delay has been served and the block
/// executes instead of being re-deferred.
const DELAY_UNTIL_PREFIX: &str = "_delay_until:";

/// Instance-metadata key holding `block_id`'s delay marker. A JSON `null`
/// value means "no marker" (how composite iteration resets clear it).
pub(crate) fn delay_marker_key(block_id: &orch8_types::ids::BlockId) -> String {
    format!("{DELAY_UNTIL_PREFIX}{}", block_id.as_str())
}

/// `PostgreSQL` stores `next_fire_at` at microsecond precision. Round delay
/// markers up to the same precision so claiming at the persisted fire time
/// also satisfies the marker. This applies to legacy markers with nanoseconds.
pub(crate) fn fire_at_storage_precision(fire_at: DateTime<Utc>) -> DateTime<Utc> {
    let nanos = fire_at.nanosecond();
    let micros = fire_at
        .with_nanosecond(nanos - nanos % 1_000)
        .unwrap_or(fire_at);
    if nanos.is_multiple_of(1_000) {
        micros
    } else {
        micros
            .checked_add_signed(chrono::Duration::microseconds(1))
            .unwrap_or(fire_at)
    }
}

/// Resolve the step's `delay` into a deferral target, or `None` when the
/// step may run now.
///
/// The deferral target is recorded in instance metadata
/// (`"_delay_until:<block_id>": <rfc3339>`) the first time the step is
/// reached and is **final**: an early wake (a signal sweep re-arm, an
/// operator reschedule, a parallel sibling's retry) re-defers to the
/// recorded instant instead of restarting the delay from the current
/// clock. Recomputing on every claim turned "early approval + `delay: 24h`"
/// into a livelock where the delay restarted each tick (ENG-R-N1). Once the
/// clock reaches the recorded instant the delay is served and stays served,
/// so retries of the step do not re-delay.
async fn step_delay_until(
    storage: &(impl crate::control::ExecutionControl + ?Sized),
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    clock: &SharedClock,
    outputs: &OutputsSnapshot,
) -> Result<Option<DateTime<Utc>>, EngineError> {
    // D-06: a legacy `sleep` step over the in-process cap is served as a
    // durable delay (same marker, same early-wake semantics) instead of
    // failing, so sequences persisted before the cap keep working.
    let sleep_ms = if step_def.delay.is_none() {
        crate::handlers::builtin::over_cap_sleep_ms(&step_def.handler, &step_def.params)
    } else {
        None
    };
    let dynamic = step_def.handler == "asl_wait";
    if step_def.delay.is_none() && sleep_ms.is_none() && !dynamic {
        return Ok(None);
    }

    let now = clock.now();
    let marker_key = delay_marker_key(&step_def.id);
    // Read the durable marker, not just the claim-time snapshot: a parallel
    // sibling on the tree path may have written it after this claim.
    let recorded = |meta: &serde_json::Value| {
        meta.get(&marker_key)
            .and_then(|v| v.as_str())
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|until| fire_at_storage_precision(until.with_timezone(&Utc)))
    };
    let mut until = recorded(&instance.metadata);
    if until.is_none()
        && let Some(fresh) = storage.backend().get_instance(instance.id).await?
    {
        until = recorded(&fresh.metadata);
    }
    if let Some(until) = until {
        return Ok((now < until).then_some(until));
    }

    let fire_at = match (&step_def.delay, sleep_ms) {
        (None, None) if dynamic => {
            let backend = storage.backend();
            let context =
                crate::handlers::step_block::context_for_step(backend, instance, step_def).await?;
            let params =
                resolve_templates_in_params(backend, instance, &context, &step_def.params, outputs)
                    .await?;
            crate::calendar_delay::asl_wait_deadline(now, &params)
                .map_err(|error| EngineError::InvalidConfig(error.to_owned()))?
        }
        (Some(delay), _) => crate::scheduling::delay::calculate_next_fire_at(
            now,
            delay,
            &instance.timezone,
            Some(&instance.context.config),
        ),
        (None, Some(ms)) => i64::try_from(ms)
            .ok()
            .and_then(chrono::Duration::try_milliseconds)
            .and_then(|d| now.checked_add_signed(d))
            .unwrap_or(now),
        (None, None) => return Ok(None),
    };

    let fire_at = fire_at_storage_precision(fire_at);
    storage
        .merge_instance_metadata(
            instance.id,
            &serde_json::json!({ marker_key: fire_at.to_rfc3339() }),
        )
        .await?;
    Ok((!dynamic || now < fire_at).then_some(fire_at))
}

/// Next opening of the step's `send_window`, or `None` when inside it (or
/// when the step has no window).
fn send_window_opens_at(
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    clock: &SharedClock,
) -> Option<DateTime<Utc>> {
    let window = step_def.send_window.as_ref()?;
    crate::scheduling::send_window::check_window(clock.now(), window, &instance.timezone)
}

/// `retry_after` when the step's `rate_limit_key` is exhausted, else `None`.
async fn rate_limit_retry_at(
    storage: &dyn StorageBackend,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    clock: &SharedClock,
) -> Result<Option<DateTime<Utc>>, EngineError> {
    let Some(key) = &step_def.rate_limit_key else {
        return Ok(None);
    };

    let resource_key = orch8_types::ids::ResourceKey::new(key.clone());
    let check = storage
        .check_rate_limit(&instance.tenant_id, &resource_key, clock.now())
        .await?;

    if let orch8_types::rate_limit::RateLimitCheck::Exceeded { retry_after } = check {
        info!(
            instance_id = %instance.id,
            block_id = %step_def.id,
            resource_key = %key,
            retry_after = %retry_after,
            "rate limit exceeded, deferring instance"
        );
        crate::metrics::inc(crate::metrics::RATE_LIMITS_EXCEEDED);
        return Ok(Some(retry_after));
    }
    Ok(None)
}

/// Shared step preamble for the flat and tree dispatch paths: saved retry
/// deadline, `delay`, then
/// `send_window`, then `rate_limit_key`, then the global `rate_budget` (in
/// that order — a token is only consumed once the step is otherwise allowed
/// to run). Returns the
/// instant the instance must be parked until, or `None` to proceed.
///
/// Pure with respect to instance state: callers own the Running → Scheduled
/// transition (the flat path via `transition_instance`, the tree path via
/// [`park_tree_instance_until`], after runnable work in the evaluation settles).
pub(crate) async fn step_preamble_deferral(
    storage: &(impl crate::control::ExecutionControl + ?Sized),
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    clock: &SharedClock,
    outputs: &OutputsSnapshot,
) -> Result<Option<DateTime<Utc>>, EngineError> {
    if step_def.retry.is_some()
        && let Some(previous) = storage
            .backend()
            .get_block_output(instance.id, &step_def.id)
            .await?
        && previous.output_ref.as_deref() == Some("__retry__")
        && let Some(value) = previous
            .output
            .get("_retry_fire_at")
            .filter(|v| !v.is_null())
    {
        let retry_at: DateTime<Utc> = serde_json::from_value(value.clone()).map_err(|error| {
            orch8_types::error::StorageError::Query(format!(
                "invalid persisted retry deadline: {error}"
            ))
        })?;
        if retry_at > clock.now() {
            return Ok(Some(retry_at));
        }
    }
    if let Some(fire_at) = step_delay_until(storage, instance, step_def, clock, outputs).await? {
        debug!(
            instance_id = %instance.id,
            block_id = %step_def.id,
            fire_at = %fire_at,
            "step delayed, re-scheduling instance"
        );
        return Ok(Some(fire_at));
    }
    if let Some(next_open) = send_window_opens_at(instance, step_def, clock) {
        debug!(
            instance_id = %instance.id,
            block_id = %step_def.id,
            next_open = %next_open,
            "step outside send window, deferring"
        );
        return Ok(Some(next_open));
    }
    if let Some(retry_after) =
        rate_limit_retry_at(storage.backend(), instance, step_def, clock).await?
    {
        return Ok(Some(retry_after));
    }
    Box::pin(crate::step_placement::rate_budget_retry_at(
        storage.backend(),
        instance,
        step_def,
        clock.now(),
    ))
    .await
}

/// Tree-path counterpart of the flat path's Running → Scheduled deferral.
///
/// Up to two parallel leaves are dispatched concurrently, so the sibling may
/// already have parked the instance; a strict `transition_instance` would
/// then error and abort the tick. Instead: CAS Running → Scheduled, and if
/// that loses because the instance is already Scheduled for a *later*
/// instant, pull its fire time in to ours (an early wake is harmless — the
/// sibling's own preamble re-defers it to its final marker).
pub(crate) async fn park_tree_instance_until(
    storage: &dyn StorageBackend,
    instance_id: orch8_types::ids::InstanceId,
    claim_token: DateTime<Utc>,
    fire_at: DateTime<Utc>,
) -> Result<(), EngineError> {
    if storage
        .conditional_update_claimed_instance_state(
            instance_id,
            claim_token,
            InstanceState::Running,
            InstanceState::Scheduled,
            Some(fire_at),
        )
        .await?
    {
        return Ok(());
    }
    if let Some(current) = storage.get_instance(instance_id).await?
        && current.state == InstanceState::Scheduled
        && current.next_fire_at.is_none_or(|t| t > fire_at)
    {
        storage
            .conditional_update_claimed_instance_state(
                instance_id,
                claim_token,
                InstanceState::Scheduled,
                InstanceState::Scheduled,
                Some(fire_at),
            )
            .await?;
    }
    Ok(())
}

/// Park a Running flat-path instance until `fire_at`.
async fn defer_flat_instance(
    storage: &dyn StorageBackend,
    instance: &orch8_types::instance::TaskInstance,
    fire_at: DateTime<Utc>,
) -> Result<(), EngineError> {
    crate::lifecycle::transition_claimed_instance(
        storage,
        instance.id,
        Some(&instance.tenant_id),
        instance.updated_at,
        InstanceState::Running,
        InstanceState::Scheduled,
        Some(fire_at),
    )
    .await
}

/// Check if the step has a delay and defer if so. Returns `true` if deferred.
/// See [`step_delay_until`] for the marker semantics.
#[cfg(test)]
pub(super) async fn check_step_delay(
    storage: &dyn StorageBackend,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    clock: &SharedClock,
) -> Result<bool, EngineError> {
    let Some(fire_at) =
        step_delay_until(storage, instance, step_def, clock, &OutputsSnapshot::new()).await?
    else {
        return Ok(false);
    };
    defer_flat_instance(storage, instance, fire_at).await?;
    Ok(true)
}

/// Check rate limit for this step. Returns `true` if rate-limited and deferred.
#[cfg(test)]
pub(super) async fn check_step_rate_limit(
    storage: &dyn StorageBackend,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    clock: &SharedClock,
) -> Result<bool, EngineError> {
    let Some(retry_after) = rate_limit_retry_at(storage, instance, step_def, clock).await? else {
        return Ok(false);
    };
    defer_flat_instance(storage, instance, retry_after).await?;
    Ok(true)
}

/// Check if a human-in-the-loop step has received its input signal.
///
/// If the response signal exists, stores it as block output and returns `false` (continue).
/// If not received yet, pauses the instance and returns `true` (deferred).
///
/// Visibility: `pub` so integration tests under `tests/human_input_coverage.rs`
/// can drive the signal-validation path directly without stringing up the full
/// tick loop. Still called exclusively from `process_step_block` in-crate.
/// Accept a human-input `value` for a gated step: persist the canonical
/// `{ "value": <choice> }` block output (tagged with [`HUMAN_GATE_MARKER`]
/// so durability recovery can tell it apart from a completed handler
/// output) and merge it into `context.data[store_key]`. Shared by the real
/// signal path and the dry-run auto-approve path so both produce identical
/// post-approval state.
async fn accept_human_input(
    storage: &(impl crate::control::ExecutionControl + ?Sized),
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    human_def: &orch8_types::sequence::HumanInputDef,
    value: String,
    evidence: Option<serde_json::Map<String, serde_json::Value>>,
    signal: Option<&orch8_types::signal::Signal>,
) -> Result<bool, EngineError> {
    let store_key = human_def
        .store_as
        .clone()
        .unwrap_or_else(|| step_def.id.as_str().to_owned());
    let mut output_json = serde_json::json!({
        "value": value.clone(),
        // Marks this row as a gate acceptance rather than a completed
        // handler output — see HUMAN_GATE_MARKER.
        HUMAN_GATE_MARKER: true,
    });
    // Decision evidence (who/what decided, with what confidence) rides on
    // the acceptance row so the audit trail survives with the output.
    if let (Some(extra), Some(obj)) = (evidence, output_json.as_object_mut()) {
        obj.extend(extra);
    }

    let output = orch8_types::output::BlockOutput {
        id: uuid::Uuid::now_v7(),
        instance_id: instance.id,
        block_id: step_def.id.clone(),
        output: output_json.clone(),
        output_ref: None,
        output_size: u32::try_from(output_json.to_string().len()).unwrap_or(u32::MAX),
        attempt: 0,
        created_at: chrono::Utc::now(),
    };
    if storage.execution_claim().is_some()
        && instance.context.runtime.run_id.is_some()
        && let Some(record) = storage
            .backend()
            .get_current_await(&instance.tenant_id, instance.id, &step_def.id)
            .await?
    {
        crate::durable_await::accept(
            storage, instance, &record, &store_key, &value, output, signal,
        )
        .await?;
        return Ok(signal.is_some());
    }
    storage.save_block_output(&output).await?;

    // Per-key JSONB merge — the rest of `context.data` is preserved.
    storage
        .merge_context_data(instance.id, &store_key, &serde_json::Value::String(value))
        .await?;
    Ok(false)
}

/// Instance-metadata key holding a gate's deferred model prediction. A JSON
/// `null` value means "not consulted" (composite iteration resets clear it).
pub(crate) fn auto_decide_marker_key(block_id: &orch8_types::ids::BlockId) -> String {
    format!("_auto_decide:{}", block_id.as_str())
}

/// The prediction recorded when the model was consulted but not confident
/// enough, if any.
fn deferred_prediction(
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
) -> Option<serde_json::Value> {
    instance
        .metadata
        .get(auto_decide_marker_key(&step_def.id))
        .filter(|v| v.is_object())
        .cloned()
}

/// Free text carried by a human-input signal that is not a valid choice:
/// an explicit `text`/`comment` field, or a `value` that isn't a choice id.
fn reply_text(payload: &serde_json::Value) -> Option<&str> {
    ["text", "comment", "value"]
        .iter()
        .find_map(|k| payload.get(*k).and_then(|v| v.as_str()))
        .filter(|t| !t.trim().is_empty())
}

/// Endpoint for a gate's `auto_decide`, with any `credentials://` reference
/// in `api_key` resolved in the instance's tenant scope.
async fn auto_decide_endpoint(
    storage: &dyn StorageBackend,
    instance: &orch8_types::instance::TaskInstance,
    auto: &orch8_types::sequence::AutoDecideDef,
) -> Result<crate::handlers::jev::JevEndpoint, orch8_types::error::StepError> {
    // Sub-tenant sandbox: `auto_decide` spends the operator's model key or
    // dereferences a stored credential — never for an embedded end customer's
    // sequence. The gate then fails safe to a human.
    if crate::embed_sandbox::is_sandboxed(storage, instance)
        .await
        .map_err(|e| orch8_types::error::StepError::Retryable {
            message: format!("embed sandbox lookup failed: {e}"),
            details: None,
        })?
    {
        return Err(orch8_types::error::StepError::Permanent {
            message: "embed sandbox: wait_for_input.auto_decide is not allowed in a sequence \
                      authored by an embedded sub-tenant"
                .into(),
            details: None,
        });
    }
    let mut api_key = auto.api_key.clone().map(serde_json::Value::String);
    if let Some(key) = api_key.as_mut() {
        crate::credentials::resolve_in_value(storage, instance.tenant_id.as_str(), key).await?;
    }
    Ok(crate::handlers::jev::JevEndpoint {
        base_url: auto.base_url.clone(),
        api_key: api_key.and_then(|v| v.as_str().map(str::to_owned)),
        model: auto.model.clone(),
        timeout_ms: None,
    })
}

/// Choice criteria for a gate: every effective choice value → its label.
fn gate_criteria(
    human_def: &orch8_types::sequence::HumanInputDef,
) -> serde_json::Map<String, serde_json::Value> {
    human_def
        .effective_choices()
        .into_iter()
        .map(|c| (c.value, serde_json::Value::String(c.label)))
        .collect()
}

fn gate_instructions<'a>(
    human_def: &'a orch8_types::sequence::HumanInputDef,
    auto: &'a orch8_types::sequence::AutoDecideDef,
) -> &'a str {
    auto.instructions
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| Some(human_def.prompt.as_str()).filter(|s| !s.trim().is_empty()))
        .unwrap_or("Which option should be chosen for this request?")
}

/// Ask the model to decide the gate. Returns `true` when it accepted the
/// gate; `false` when the step must park for a human (low confidence, a
/// prediction already recorded on an earlier entry, or the model being
/// unavailable — the gate always fails safe to a human).
async fn auto_decide_gate(
    storage: &(impl crate::control::ExecutionControl + ?Sized),
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    human_def: &orch8_types::sequence::HumanInputDef,
    auto: &orch8_types::sequence::AutoDecideDef,
) -> Result<bool, EngineError> {
    // Consulted before and deferred: the human decides; don't re-ask (and
    // re-bill) on every wake of the parked step.
    if deferred_prediction(instance, step_def).is_some() {
        return Ok(false);
    }
    let state = match &step_def.context_access {
        Some(access) => instance.context.filtered(access).data,
        None => instance.context.data.clone(),
    };
    let decision = match auto_decide_endpoint(storage.backend(), instance, auto).await {
        Ok(endpoint) => {
            crate::handlers::jev::decide_choice(
                &endpoint,
                &state,
                gate_instructions(human_def, auto),
                gate_criteria(human_def),
            )
            .await
        }
        Err(e) => Err(e),
    };
    let decision = match decision {
        Ok(d) => d,
        Err(e) => {
            warn!(
                instance_id = %instance.id,
                block_id = %step_def.id,
                error = %e,
                "auto_decide: decision model unavailable; deferring to a human"
            );
            crate::metrics::inc_with(crate::metrics::AUTO_DECIDE, &[("outcome", "error")]);
            return Ok(false);
        }
    };
    let valid = human_def
        .effective_choices()
        .iter()
        .any(|c| c.value == decision.choice);
    let prediction = serde_json::json!({
        "choice": decision.choice,
        "confidence": decision.confidence,
        "probabilities": decision.probabilities,
        "model": decision.model,
        "threshold": auto.threshold,
    });
    if valid && decision.confidence >= auto.threshold {
        let mut evidence = serde_json::Map::new();
        evidence.insert("_decided_by".into(), serde_json::json!("jev"));
        evidence.insert("_auto_decide".into(), prediction);
        accept_human_input(
            storage,
            instance,
            step_def,
            human_def,
            decision.choice,
            Some(evidence),
            None,
        )
        .await?;
        crate::metrics::inc_with(crate::metrics::AUTO_DECIDE, &[("outcome", "accepted")]);
        debug!(
            instance_id = %instance.id,
            block_id = %step_def.id,
            confidence = decision.confidence,
            "auto_decide: gate decided by model"
        );
        return Ok(true);
    }
    storage
        .merge_instance_metadata(
            instance.id,
            &serde_json::json!({ auto_decide_marker_key(&step_def.id): prediction }),
        )
        .await?;
    crate::metrics::inc_with(crate::metrics::AUTO_DECIDE, &[("outcome", "deferred")]);
    debug!(
        instance_id = %instance.id,
        block_id = %step_def.id,
        confidence = decision.confidence,
        threshold = auto.threshold,
        "auto_decide: below threshold; deferring to a human"
    );
    Ok(false)
}

/// Map a free-text reply onto one of the gate's choices. `None` when the
/// model is unavailable or not confident enough (the reply is then rejected
/// as before).
async fn interpret_reply(
    storage: &dyn StorageBackend,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    human_def: &orch8_types::sequence::HumanInputDef,
    auto: &orch8_types::sequence::AutoDecideDef,
    text: &str,
) -> Option<(String, serde_json::Map<String, serde_json::Value>)> {
    let endpoint = auto_decide_endpoint(storage, instance, auto).await.ok()?;
    let state = serde_json::json!({"question": human_def.prompt, "reply": text});
    let decision = match crate::handlers::jev::decide_choice(
        &endpoint,
        &state,
        "Which option does the `reply` choose in answer to `question`?",
        gate_criteria(human_def),
    )
    .await
    {
        Ok(d) => d,
        Err(e) => {
            warn!(
                instance_id = %instance.id,
                block_id = %step_def.id,
                error = %e,
                "auto_decide: could not interpret free-text reply"
            );
            return None;
        }
    };
    let valid = human_def
        .effective_choices()
        .iter()
        .any(|c| c.value == decision.choice);
    if !valid || decision.confidence < auto.threshold {
        return None;
    }
    let mut evidence = serde_json::Map::new();
    evidence.insert("_decided_by".into(), serde_json::json!("human_reply"));
    evidence.insert(
        "_auto_decide".into(),
        serde_json::json!({
            "reply": text,
            "choice": decision.choice,
            "confidence": decision.confidence,
            "probabilities": decision.probabilities,
            "model": decision.model,
        }),
    );
    Some((decision.choice, evidence))
}

/// [`check_human_input_at`] evaluated at the real current time. Kept as the
/// stable public entry point for integration tests and external callers.
pub async fn check_human_input(
    storage: &dyn StorageBackend,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    human_def: &orch8_types::sequence::HumanInputDef,
) -> Result<bool, EngineError> {
    check_human_input_at(storage, instance, step_def, human_def, Utc::now()).await
}

/// [`check_human_input`] with an explicit "now" — the scheduler passes its
/// clock's instant here so input timeouts respect virtual time in tests.
pub async fn check_human_input_at(
    storage: &dyn StorageBackend,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    human_def: &orch8_types::sequence::HumanInputDef,
    now: DateTime<Utc>,
) -> Result<bool, EngineError> {
    check_human_input_at_control(
        storage,
        instance,
        step_def,
        human_def,
        now,
        instance.updated_at,
    )
    .await
}

/// Check a gate with the original lease captured by the scheduler.
pub(crate) async fn check_human_input_at_with_claim(
    storage: &dyn StorageBackend,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    human_def: &orch8_types::sequence::HumanInputDef,
    now: DateTime<Utc>,
    claim_token: DateTime<Utc>,
) -> Result<bool, EngineError> {
    let control = crate::control::ClaimedControl::new(storage, instance.id, claim_token);
    check_human_input_at_control(&control, instance, step_def, human_def, now, claim_token).await
}

#[allow(clippy::too_many_lines)]
async fn check_human_input_at_control(
    storage: &(impl crate::control::ExecutionControl + ?Sized),
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    human_def: &orch8_types::sequence::HumanInputDef,
    now: DateTime<Utc>,
    claim_token: DateTime<Utc>,
) -> Result<bool, EngineError> {
    let mut durable_wait =
        crate::durable_await::register(storage, instance, step_def, human_def).await?;
    if let Some(wait) = &durable_wait {
        if wait.status == orch8_types::await_record::AwaitStatus::Resolved {
            return Ok(false);
        }
        if wait.status == orch8_types::await_record::AwaitStatus::Cancelled {
            return Err(EngineError::ClaimLost {
                instance_id: instance.id,
            });
        }
    }
    // Dry-run auto-approve: resolve the gate with the default (first) choice so
    // the simulation flows past human gates instead of pausing. Behaviorally
    // identical to a received valid signal carrying that choice. Only when both
    // dry_run and dry_run_auto_approve are set on the instance.
    //
    // Note: always picks the first effective choice, so a dry-run only exercises
    // the default branch of any post-gate routing — not the alternatives.
    if instance.context.runtime.dry_run && instance.context.runtime.dry_run_auto_approve {
        let value = human_def
            .effective_choices()
            .into_iter()
            .next()
            .map_or_else(|| "approved".to_string(), |c| c.value);
        debug!(
            instance_id = %instance.id,
            block_id = %step_def.id,
            choice = %value,
            "dry-run: auto-approving human gate with default choice"
        );
        accept_human_input(storage, instance, step_def, human_def, value, None, None).await?;
        return Ok(false); // Continue execution
    }

    let mut signal_name = String::with_capacity(12 + step_def.id.as_str().len());
    signal_name.push_str("human_input:");
    signal_name.push_str(step_def.id.as_str());

    // Check if the response signal has already been delivered.
    let signals = storage.backend().get_pending_signals(instance.id).await?;
    // Compute the allowed choices once, not per matching signal (each call
    // allocates a fresh Vec).
    let effective_choices = human_def.effective_choices();
    for signal in &signals {
        if let orch8_types::signal::SignalType::Custom(name) = &signal.signal_type
            && *name == signal_name
        {
            if let Some(wait) = &durable_wait
                && (wait.status != orch8_types::await_record::AwaitStatus::Pending
                    || !crate::durable_await::matches_response(wait, signal)
                    || wait
                        .deadline_at
                        .is_some_and(|deadline| signal.created_at > deadline))
            {
                storage
                    .mark_signal_delivered(instance.id, signal.id)
                    .await?;
                continue;
            }
            // Delayed event callbacks must not approve a later activation of
            // the same block. Untagged manual/legacy replies retain their API.
            if step_def.handler == "wait_for_event"
                && let Some(source_wait) = signal.payload.get("event_wait")
            {
                let current = storage
                    .backend()
                    .get_event_wait(instance.id, step_def.id.as_str())
                    .await?;
                let current_id = current.as_ref().map(|wait| wait.id.to_string());
                if source_wait.as_str() != current_id.as_deref() || current_id.is_none() {
                    storage
                        .mark_signal_delivered(instance.id, signal.id)
                        .await?;
                    continue;
                }
            }
            // Strict validation: payload must be `{"value": "<string>"}` where
            // `<string>` is one of `human_def.effective_choices()[].value`.
            // On malformed/invalid payload we mark the signal delivered (so a
            // poison message can't replay forever) but keep the block waiting
            // by falling through to the reschedule branch.
            let candidate = signal.payload.get("value").and_then(|v| v.as_str());
            let Some(value) =
                candidate.filter(|v| effective_choices.iter().any(|c| c.value == **v))
            else {
                // A free-text reply ("sure, go ahead") can still be mapped
                // onto a choice when the gate opted into auto_decide.
                if let Some(auto) = human_def
                    .auto_decide
                    .as_ref()
                    .filter(|a| a.interpret_replies)
                    && let Some(text) = reply_text(&signal.payload)
                    && let Some((value, evidence)) = interpret_reply(
                        storage.backend(),
                        instance,
                        step_def,
                        human_def,
                        auto,
                        text,
                    )
                    .await
                {
                    let atomic_signal = accept_human_input(
                        storage,
                        instance,
                        step_def,
                        human_def,
                        value,
                        Some(evidence),
                        Some(signal),
                    )
                    .await?;
                    if !atomic_signal {
                        storage
                            .mark_signal_delivered(instance.id, signal.id)
                            .await?;
                    }
                    debug!(
                        instance_id = %instance.id,
                        block_id = %step_def.id,
                        "human input: free-text reply interpreted and accepted"
                    );
                    return Ok(false);
                }
                warn!(
                    instance_id = %instance.id,
                    block_id = %step_def.id,
                    payload = %signal.payload,
                    "human input: payload rejected (missing `value` field or \
                     not in effective_choices); marking delivered, staying waiting"
                );
                storage
                    .mark_signal_delivered(instance.id, signal.id)
                    .await?;
                continue;
            };

            // Valid input — canonical output shape and context merge. When
            // the model was consulted first and deferred, record its
            // prediction next to the human answer: a labelled example for
            // threshold tuning.
            let evidence = deferred_prediction(instance, step_def).map(|pred| {
                let agreed = pred.get("choice").and_then(|c| c.as_str()) == Some(value);
                let mut m = serde_json::Map::new();
                m.insert("_decided_by".into(), serde_json::json!("human"));
                m.insert(
                    "_auto_decide".into(),
                    serde_json::json!({"prediction": pred, "agreed": agreed}),
                );
                m
            });
            let atomic_signal = accept_human_input(
                storage,
                instance,
                step_def,
                human_def,
                value.to_string(),
                evidence,
                Some(signal),
            )
            .await?;
            if !atomic_signal {
                storage
                    .mark_signal_delivered(instance.id, signal.id)
                    .await?;
            }
            debug!(
                instance_id = %instance.id,
                block_id = %step_def.id,
                "human input accepted"
            );
            return Ok(false); // Continue execution
        }
    }

    // Durability recovery: the gate may already have been accepted on a
    // previous attempt whose handler then crashed or failed retryably. The
    // acceptance row (marked with `HUMAN_GATE_MARKER`) survives — but the
    // `human_input:` signal was already marked delivered, so scanning pending
    // signals alone would park the instance forever (or, on the fast path,
    // skip the step as "completed" without its handler ever finishing).
    // Treat the step's latest non-bookkeeping output carrying the marker as
    // a satisfied gate so the handler (re-)runs.
    //
    // Rows are scanned newest-first skipping `__in_progress__`/`__retry__`
    // bookkeeping; a real handler output (or timeout-escalation marker) as
    // the latest effective row means the step genuinely completed — e.g. a
    // gated step inside a loop body must wait for FRESH input on the next
    // iteration, not auto-pass on the previous iteration's acceptance.
    if durable_wait.is_none()
        && gate_previously_accepted(storage.backend(), instance.id, &step_def.id).await?
    {
        debug!(
            instance_id = %instance.id,
            block_id = %step_def.id,
            "human input: previous acceptance recovered from outputs, gate satisfied"
        );
        return Ok(false); // Continue execution
    }

    if let Some(wait) = durable_wait.as_mut()
        && wait.status == orch8_types::await_record::AwaitStatus::Pending
        && wait.deadline_at.is_some_and(|deadline| now > deadline)
    {
        crate::durable_await::expire(storage, instance, wait, step_def, human_def).await?;
        wait.status = orch8_types::await_record::AwaitStatus::TimedOut;
    }
    if durable_wait
        .as_ref()
        .is_some_and(|wait| wait.status == orch8_types::await_record::AwaitStatus::TimedOut)
    {
        if human_def.escalation_handler.is_some() {
            return Ok(true);
        }
        return Err(EngineError::StepTimeout {
            block_id: step_def.id.clone(),
            timeout: human_def.timeout.unwrap_or_default(),
        });
    }
    // Confidence-gated automation: consult the decision model once per gate
    // entry. Confident → accept now; otherwise park for a human as usual.
    if durable_wait
        .as_ref()
        .is_none_or(|wait| wait.status == orch8_types::await_record::AwaitStatus::Pending)
        && let Some(auto) = &human_def.auto_decide
        && auto_decide_gate(storage, instance, step_def, human_def, auto).await?
    {
        return Ok(false); // Continue execution
    }

    // No response yet. Check timeout.
    if let Some(timeout) = human_def.timeout {
        let baseline = instance
            .context
            .runtime
            .current_step_started_at
            .or(instance.context.runtime.started_at);
        if let Some(started) = baseline {
            let elapsed = now - started;
            if elapsed > chrono::Duration::from_std(timeout).unwrap_or(chrono::Duration::days(365))
            {
                // Timeout expired — fail or escalate.
                if let Some(ref escalation) = human_def.escalation_handler {
                    debug!(
                        instance_id = %instance.id,
                        block_id = %step_def.id,
                        escalation = %escalation,
                        "human input timeout, escalating"
                    );
                    // Store escalation marker as output so the next step can handle it.
                    let output = orch8_types::output::BlockOutput {
                        id: uuid::Uuid::now_v7(),
                        instance_id: instance.id,
                        block_id: step_def.id.clone(),
                        output: serde_json::json!({
                            "_escalated": true,
                            "_escalation_handler": escalation,
                            "_timeout_seconds": timeout.as_secs()
                        }),
                        output_ref: None,
                        output_size: 0,
                        attempt: 0,
                        created_at: chrono::Utc::now(),
                    };
                    crate::handlers::step::persist_output(
                        storage.backend(),
                        &output,
                        Some(claim_token),
                    )
                    .await?;
                    // Re-schedule immediately so the next tick sees the block
                    // output in completed_blocks and skips this step.
                    crate::lifecycle::transition_claimed_instance(
                        storage.backend(),
                        instance.id,
                        Some(&instance.tenant_id),
                        claim_token,
                        InstanceState::Running,
                        InstanceState::Scheduled,
                        Some(now),
                    )
                    .await?;
                    return Ok(true); // Deferred — do NOT fall through to the step handler
                }
                return Err(EngineError::StepTimeout {
                    block_id: step_def.id.clone(),
                    timeout,
                });
            }
        }
    }

    // Still waiting — caller is responsible for the instance state transition.
    // The flat-path caller (execute_step_block) transitions Running -> Scheduled
    // with a delay; the tree-path caller (execute_step_node) sets the node to
    // Waiting and lets process_tick transition the instance to Waiting.
    debug!(
        instance_id = %instance.id,
        block_id = %step_def.id,
        "waiting for human input, deferring"
    );
    Ok(true) // Deferred
}

/// [`check_human_input_at`] recovery scan: does the step's latest effective
/// output (ignoring `__in_progress__` sentinels and `__retry__` markers) show
/// a prior gate acceptance?
///
/// Fetches the instance's outputs only when no pending `human_input:` signal
/// matched — i.e. once per park evaluation, not per tick.
async fn gate_previously_accepted(
    storage: &dyn StorageBackend,
    instance_id: orch8_types::ids::InstanceId,
    block_id: &orch8_types::ids::BlockId,
) -> Result<bool, EngineError> {
    let outputs = storage.get_all_outputs(instance_id).await?;
    let mut latest: Option<&orch8_types::output::BlockOutput> = None;
    for o in &outputs {
        if o.block_id != *block_id
            || matches!(
                o.output_ref.as_deref(),
                Some(IN_PROGRESS_SENTINEL | "__retry__")
            )
        {
            continue;
        }
        if latest.is_none_or(|l| (o.created_at, o.id) >= (l.created_at, l.id)) {
            latest = Some(o);
        }
    }
    Ok(latest.is_some_and(|o| o.output.get(HUMAN_GATE_MARKER).is_some()))
}

/// Fast-path completed-set guard for `wait_for_input` steps. A gated step can
/// land in `get_completed_block_ids` on gate acceptance ALONE (the acceptance
/// row has `output_ref: None`). Skipping it in the flat loop would advance
/// the instance while the step's side-effecting handler never finished (after
/// a mid-handler crash or retryable failure). Consult the step's latest
/// output and re-execute unless it proves the handler actually completed
/// (at-least-once, same contract as the `__in_progress__` sentinel).
pub(super) async fn gated_step_incomplete(
    storage: &dyn StorageBackend,
    instance_id: orch8_types::ids::InstanceId,
    block_id: &orch8_types::ids::BlockId,
) -> Result<bool, EngineError> {
    let Some(latest) = storage.get_block_output(instance_id, block_id).await? else {
        return Ok(true);
    };
    Ok(match latest.output_ref.as_deref() {
        // Inline row: a real handler output or a timeout-escalation marker
        // means the step finished; the gate-acceptance marker key means only
        // the GATE completed — the handler must still (re-)run.
        None => latest.output.get(HUMAN_GATE_MARKER).is_some(),
        // Bookkeeping rows never prove completion.
        Some(IN_PROGRESS_SENTINEL | "__retry__") => true,
        // Any other ref is an externalized real output — completed.
        Some(_) => false,
    })
}

/// Execute a single step block within an instance.
/// Returns `StepOutcome` wrapped in `Result` — the outcome tells the caller
/// whether to continue executing more blocks or stop.
#[allow(clippy::too_many_lines)]
pub(super) async fn execute_step_block(
    ctx: &super::InstanceRunCtx<'_>,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
) -> Result<StepOutcome, EngineError> {
    let storage = ctx.storage;
    let handlers = ctx.handlers;
    let webhook_config = ctx.webhook_config;
    let externalize_threshold = ctx.externalize_threshold;
    let cancel = ctx.cancel;
    let clock = ctx.clock;
    let claim_token = ctx.claim_token;
    let control = crate::control::ClaimedControl::new(storage.as_ref(), instance.id, claim_token);

    let instance_id = instance.id;

    // Debug mode: if instance has breakpoints set and this step is in the list, pause.
    if let Some(breakpoints) = instance.metadata.get("_debug_breakpoints")
        && let Some(arr) = breakpoints.as_array()
        && arr.iter().any(|v| v.as_str() == Some(step_def.id.as_str()))
    {
        debug!(
            instance_id = %instance_id,
            block_id = %step_def.id,
            "debug breakpoint hit, pausing instance"
        );
        crate::lifecycle::transition_claimed_instance(
            storage.as_ref(),
            instance_id,
            Some(&instance.tenant_id),
            claim_token,
            InstanceState::Running,
            InstanceState::Paused,
            None,
        )
        .await?;
        return Ok(StepOutcome::Deferred);
    }

    let local_only = handlers.requires_local_dispatch(&instance.tenant_id);
    let dispatch_started = if instance.context.runtime.current_step.as_ref() == Some(&step_def.id) {
        instance
            .context
            .runtime
            .current_step_started_at
            .unwrap_or_else(|| clock.now())
    } else {
        clock.now()
    };
    let dispatch_fence = if local_only {
        None
    } else {
        crate::handlers::step_dispatch::prepare_dispatch_fence(
            storage.as_ref(),
            instance,
            step_def,
            claim_token,
            &orch8_storage::worker_invocation::WorkerDispatchSelection::Flat {
                step_started_at: dispatch_started,
            },
        )
        .await?
    };

    // One outputs snapshot for the whole invocation, shared by the `when`
    // guard below and `prepare_step` further down — previously each built
    // its own, doubling the `get_all_outputs` fetch per templated step.
    // Lazy (`OnceCell`): it costs nothing unless one of them actually reads
    // it. Sharing is safe: the guard's `evaluate_condition_strict` is pure,
    // and the
    // only output-writer between guard and prepare is the human-gate accept
    // path (`accept_human_input`), whose just-accepted value was never
    // observable to `prepare_step` on the tree path anyway —
    // `execute_step_node` already evaluates guard + gate + prepare against
    // a single per-iteration snapshot, so one snapshot here unifies the two
    // dispatch paths instead of changing the contract.
    let outputs_snap = crate::handlers::param_resolve::OutputsSnapshot::new();

    // Conditional guard: evaluate `when` expression before any work. Strict
    // evaluation: a guard that fails to *parse* is a malformed step
    // definition, not a falsy condition — the lenient evaluator would
    // swallow the error to `null` and silently skip the step (M7). Fail the
    // instance via `fail_instance_with_error` instead, the same category as
    // the template/credential resolution errors below: no retry policy
    // applies to authoring errors, and the failure surfaces on the instance.
    if let Some(ref when_expr) = step_def.when {
        let outputs_val = outputs_snap.get(storage.as_ref(), instance_id).await?;
        match crate::expression::evaluate_condition_strict(
            when_expr,
            &instance.context,
            outputs_val,
        ) {
            Ok(true) => {}
            Ok(false) => {
                debug!(
                    instance_id = %instance_id,
                    block_id = %step_def.id,
                    when = %when_expr,
                    "when guard is false, skipping step"
                );
                return Ok(StepOutcome::Skipped);
            }
            Err(e) => {
                warn!(
                    instance_id = %instance_id,
                    block_id = %step_def.id,
                    when = %when_expr,
                    error = %e,
                    "when guard failed to parse, failing instance"
                );
                return fail_instance_with_error(
                    storage,
                    instance,
                    webhook_config,
                    cancel,
                    &format!("when guard on step '{}' failed to parse: {e}", step_def.id),
                )
                .await;
            }
        }
    }

    // Shared preamble (delay → send_window → rate limit), also run by the
    // tree path in `step_block::execute_step_node_with_clock`.
    if let Some(fire_at) =
        step_preamble_deferral(&control, instance, step_def, clock, &outputs_snap).await?
    {
        defer_flat_instance(storage.as_ref(), instance, fire_at).await?;
        return Ok(StepOutcome::Deferred);
    }

    // Stamp per-step start time and current step ID so wait_for_input
    // timeouts are measured correctly and the mobile notifier can identify
    // which step the instance is waiting on. Uses the scheduler clock — this
    // timestamp is the baseline for timeout scheduling decisions.
    //
    // Stamp only on the FIRST entry into a step. Re-entries (e.g. a Waiting
    // instance woken by process_waiting_deadlines) must keep the original
    // baseline — re-stamping would reset the wait_for_input timeout on every
    // wake, so it could never expire.
    let mut step_started = dispatch_started;
    if let Some(mut inst) = storage.get_instance(instance_id).await? {
        if inst.context.runtime.current_step.as_ref() == Some(&step_def.id) {
            if let Some(t) = inst.context.runtime.current_step_started_at {
                step_started = t;
            }
        } else {
            let expected_updated_at = inst.updated_at;
            inst.context.runtime.current_step = Some(step_def.id.clone());
            inst.context.runtime.current_step_started_at = Some(step_started);
            // A lost CAS (a concurrent context merge, heartbeat, or signal
            // bumped `updated_at`) used to be dropped silently, leaving
            // `current_step` pointing at the previous step — the approvals
            // API and wait_for_input timeouts then keyed off the wrong step.
            // Retry once against a fresh read, mirroring the tree path.
            if !crate::control::ExecutionControl::update_instance_context_cas(
                &control,
                instance_id,
                &inst.context,
                expected_updated_at,
            )
            .await?
            {
                let landed = match storage.get_instance(instance_id).await? {
                    Some(mut fresh)
                        if fresh.context.runtime.current_step.as_ref() != Some(&step_def.id) =>
                    {
                        let expected_updated_at = fresh.updated_at;
                        fresh.context.runtime.current_step = Some(step_def.id.clone());
                        fresh.context.runtime.current_step_started_at = Some(step_started);
                        crate::control::ExecutionControl::update_instance_context_cas(
                            &control,
                            instance_id,
                            &fresh.context,
                            expected_updated_at,
                        )
                        .await?
                    }
                    Some(fresh) => {
                        // A concurrent writer already stamped this step:
                        // adopt its baseline.
                        if let Some(t) = fresh.context.runtime.current_step_started_at {
                            step_started = t;
                        }
                        true
                    }
                    None => true,
                };
                if !landed {
                    warn!(
                        instance_id = %instance_id,
                        block_id = %step_def.id,
                        "lost CAS race stamping current_step twice; proceeding without the stamp"
                    );
                }
            }
        }
    }

    // Human-in-the-loop: if this step waits for human input, check if a response
    // signal has been delivered. If not, transition to Waiting so the approvals
    // API can discover the instance and process_signalled_instances will wake it
    // when the signal arrives.
    if let Some(human_def) = &step_def.wait_for_input {
        // Evaluate the gate against the durable per-step baseline rather than
        // the claim-time snapshot, which may still carry a *previous* step's
        // stamp (claimed before the stamp above) and would fire the timeout
        // prematurely for any gate reached after a slow earlier step.
        let mut gate_instance = instance.clone();
        // Only the tree dispatcher can supply a node activation identity.
        if let Some(metadata) = gate_instance.metadata.as_object_mut() {
            metadata.remove(crate::durable_await::ACTIVATION_KEY);
        }
        gate_instance.context.runtime.current_step = Some(step_def.id.clone());
        gate_instance.context.runtime.current_step_started_at = Some(step_started);
        let gate_instance = &gate_instance;
        if check_human_input_at_with_claim(
            storage.as_ref(),
            gate_instance,
            step_def,
            human_def,
            clock.now(),
            claim_token,
        )
        .await?
        {
            if human_def.escalation_handler.is_some()
                && let Some(wait) = storage
                    .get_current_await(&instance.tenant_id, instance.id, &step_def.id)
                    .await?
                && wait.status == orch8_types::await_record::AwaitStatus::TimedOut
            {
                return Ok(StepOutcome::Deferred);
            }
            // `wait_for_event` steps must register their event wait
            // BEFORE parking — the handler only runs after the gate is
            // satisfied, so without this the instance would park with
            // nothing listening for its events.
            let registration_control =
                crate::control::ClaimedControl::new(storage.as_ref(), instance.id, claim_token);
            crate::event_correlation::register_before_park_with_control(
                storage,
                &registration_control,
                instance,
                step_def,
            )
            .await?;
            crate::lifecycle::transition_claimed_instance(
                storage.as_ref(),
                instance_id,
                Some(&instance.tenant_id),
                claim_token,
                InstanceState::Running,
                InstanceState::Waiting,
                None,
            )
            .await?;
            return Ok(StepOutcome::Deferred);
        }
    }

    // Determine attempt number from previous output for this block. Shared
    // helper keeps retry-count semantics identical to the tree evaluator.
    let attempt = crate::handlers::param_resolve::compute_attempt(
        storage.as_ref(),
        instance_id,
        &step_def.id,
    )
    .await?;
    let mut retry_counts = crate::handlers::step::read_retry_counts(
        storage.as_ref(),
        instance_id,
        &step_def.id,
        step_def.retry.as_ref(),
    )
    .await?;

    // Resolve context snapshot + templates + credentials + cache key (shared
    // with the tree path via `step_block::prepare_step`). Reuses the outputs
    // snapshot created above (see its comment for why sharing with the
    // `when` guard is safe). Template/credential failures fail the
    // *instance*; infra errors propagate.
    let defer_credentials = !local_only
        && crate::step_placement::defers_credentials(storage.as_ref(), instance, step_def).await?;
    let mut prepared = match crate::handlers::step_block::prepare_step(
        storage.as_ref(),
        instance,
        step_def,
        &outputs_snap,
        defer_credentials,
        handlers.embed_sandbox(),
        claim_token,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(crate::handlers::step_block::PrepareError::Infra(e)) => return Err(e),
        Err(other) => {
            return fail_instance_with_error(
                storage,
                instance,
                webhook_config,
                cancel,
                &other.fail_message(),
            )
            .await;
        }
    };

    // Circuit breaker pre-flight (shared with the tree path via
    // `step_block::breaker_preflight`). Runs BEFORE the in-process vs
    // external-worker fork so it applies uniformly: an Open breaker either swaps
    // dispatch to `fallback_handler` or defers the instance for the cooldown
    // window.
    let cb_step_def: Cow<'_, orch8_types::sequence::StepDef> =
        match crate::handlers::step_block::breaker_preflight_at(
            handlers,
            instance_id,
            &instance.tenant_id,
            step_def,
            clock.now(),
        ) {
            crate::handlers::step_block::BreakerDecision::Proceed(cow) => cow,
            crate::handlers::step_block::BreakerDecision::Defer { fire_at } => {
                crate::lifecycle::transition_claimed_instance(
                    storage.as_ref(),
                    instance_id,
                    Some(&instance.tenant_id),
                    claim_token,
                    InstanceState::Running,
                    InstanceState::Scheduled,
                    Some(fire_at),
                )
                .await?;
                return Ok(StepOutcome::Deferred);
            }
        };
    // Shadow `step_def` so the rest of dispatch transparently sees the
    // fallback-swapped version (if any). `cb_step_def` owns the borrow.
    let step_def = cb_step_def.as_ref();
    // Recompute tracked-ness for the (possibly swapped) effective handler so
    // record_success/record_failure further down gate on the right name.
    let breaker_tracked = crate::circuit_breaker::is_breaker_tracked(&step_def.handler);

    // A fallback handler may not be hard-placed: resolve anything deferred.
    if prepared.credentials_deferred
        && !crate::step_placement::defers_credentials(storage.as_ref(), instance, step_def).await?
        && let Err(error) = prepared
            .resolve_deferred_credentials(storage.as_ref(), instance, claim_token)
            .await
    {
        match error {
            crate::handlers::step_block::PrepareError::Infra(error) => return Err(error),
            other => {
                return fail_instance_with_error(
                    storage,
                    instance,
                    webhook_config,
                    cancel,
                    &other.fail_message(),
                )
                .await;
            }
        }
    }
    let crate::handlers::step_block::PreparedStep {
        step_context,
        resolved_params,
        resolved_cache_key,
        carries_credentials,
        credentials_deferred: _,
    } = prepared;

    // If the handler is not registered in-process, dispatch to an external
    // worker queue. This mirrors the tree evaluator path in `step_block.rs`
    // which always dispatches unregistered handlers to external workers.
    // Placed steps (`$runtime.runtime_id`, or kinds excluding `server`) go to
    // the worker queue even when the handler is registered in-process.
    // Step/sequence placement and tenant placement policies compile into
    // `$runtime`; hard placement (region, labels, residency) always goes to
    // the worker queue so it is enforced by the claim predicate.
    let mut resolved_params = resolved_params;
    let imported_worker = crate::handlers::step_dispatch::requires_asl_worker(step_def);
    if local_only && imported_worker {
        return Err(EngineError::InvalidConfig(
            "imported task requires an external worker".into(),
        ));
    }
    if local_only
        && resolved_params
            .get(orch8_types::worker::RUNTIME_REQUIREMENTS_PARAM)
            .is_some()
    {
        return Err(EngineError::InvalidConfig(
            "local catalog execution cannot request remote placement".into(),
        ));
    }
    let hard_placed = if local_only {
        false
    } else {
        match Box::pin(crate::step_placement::apply_step_placement(
            storage.as_ref(),
            instance,
            step_def,
            &mut resolved_params,
            clock.now(),
        ))
        .await?
        {
            Ok(resolved) => resolved.is_some_and(|placement| placement.has_hard_constraints()),
            Err(message) => {
                crate::handlers::step_dispatch::record_remote_dispatch_rejection(
                    storage.as_ref(),
                    instance,
                    step_def,
                    attempt,
                    &message,
                )
                .await;
                return fail_instance_with_error(
                    storage,
                    instance,
                    webhook_config,
                    cancel,
                    &message,
                )
                .await;
            }
        }
    };
    let placed_remotely = hard_placed
        || orch8_types::worker::peek_runtime_requirements(&resolved_params)
            .is_ok_and(|requirements| requirements.is_remote_placement());
    if !local_only && (imported_worker || placed_remotely || !handlers.contains(&step_def.handler))
    {
        return match dispatch_to_external_worker(
            storage.as_ref(),
            instance,
            step_def,
            crate::handlers::step_dispatch::PreparedWorkerDispatch {
                resolved_params,
                step_context,
                attempt,
                carries_credentials,
            },
            dispatch_fence.as_ref().ok_or(EngineError::ClaimLost {
                instance_id: instance.id,
            })?,
        )
        .await?
        {
            Ok(outcome) => Ok(outcome),
            Err(message) => {
                crate::handlers::step_dispatch::record_remote_dispatch_rejection(
                    storage.as_ref(),
                    instance,
                    step_def,
                    attempt,
                    &message,
                )
                .await;
                fail_instance_with_error(storage, instance, webhook_config, cancel, &message).await
            }
        };
    }

    crate::metrics::inc(crate::metrics::STEPS_EXECUTED);

    // Write a sentinel output BEFORE executing the handler. If the process
    // crashes between handler execution and the real output save, recovery
    // finds this row as the block's latest output: it is excluded from the
    // completed-block set (so the step is NOT skipped), `compute_attempt`
    // resumes the same attempt, and the memoization guard in
    // `execute_step_dry` refuses to serve it as a cached result — so the
    // step is re-dispatched. Handlers with external side effects are then
    // gated by the `EffectGuard` receipt (at-most-once: an ambiguous prior
    // dispatch blocks automatic re-execution until resolved); side-effect-
    // free handlers simply re-run. Same contract as the tree path. The real
    // output is appended as a new row afterwards; `get_block_output`
    // (most-recent) will return the real one.
    let mut sentinel = orch8_types::output::BlockOutput {
        id: uuid::Uuid::now_v7(),
        instance_id,
        block_id: step_def.id.clone(),
        output: serde_json::json!({"_sentinel": true, "_handler": &step_def.handler}),
        output_ref: Some(IN_PROGRESS_SENTINEL.into()),
        output_size: 0,
        // Carry the REAL attempt number. Recovery reads it via
        // `compute_attempt` to resume the in-flight attempt without inflating
        // the retry count. The sentinel is disambiguated from a real output by
        // its `__in_progress__` output_ref (see the memoization guard in
        // `execute_step_dry` and `compute_attempt`), NOT by a magic attempt
        // value — the previous `u16::MAX` marker made `compute_attempt` return
        // `u16::MAX + 1` after a crash, which both re-ran the side-effectful
        // handler and immediately fast-tracked the step to the DLQ.
        attempt: u16::try_from(attempt).unwrap_or(u16::MAX),
        created_at: chrono::Utc::now(),
    };
    if !retry_counts.is_empty() {
        sentinel.output["_retry_counts"] = serde_json::json!(retry_counts);
    }
    crate::handlers::step::persist_output(storage.as_ref(), &sentinel, Some(claim_token)).await?;

    let exec_params = crate::handlers::step::StepExecParams {
        claim_token: Some(claim_token),
        instance_id,
        tenant_id: instance.tenant_id.clone(),
        block_id: step_def.id.clone(),
        handler_name: step_def.handler.clone(),
        params: resolved_params,
        context: step_context,
        attempt,
        timeout: step_def.timeout,
        externalize_threshold,
        wait_for_input: step_def.wait_for_input.clone(),
        cache_key: resolved_cache_key,
        output_schema: step_def.output_schema.clone(),
    };

    let result = crate::handlers::step::execute_step_dry(storage, handlers, exec_params)
        .await
        .map_err(|e| e.normalize_timeout_as_retryable(instance_id));

    match result {
        Err(e @ EngineError::ClaimLost { .. }) => Err(e),
        Err(e)
            if e.is_transient_storage()
                || matches!(
                    e,
                    EngineError::AdmissionBusy { .. } | EngineError::RuntimeUnavailable { .. }
                ) =>
        {
            Err(e)
        }
        Ok(block_output) => {
            crate::handlers::step::persist_output(
                storage.as_ref(),
                &block_output,
                Some(claim_token),
            )
            .await?;

            // Handler succeeded — reset the (tenant, handler) breaker. A
            // successful call is the probe that closes a half-open breaker
            // and clears any accumulated failure count.
            if breaker_tracked && let Some(cb) = handlers.circuit_breakers() {
                cb.record_success(
                    &instance.tenant_id,
                    &crate::circuit_breaker::breaker_scope(&step_def.handler, &step_def.params),
                );
            }

            // Clean up the sentinel now that the real output is persisted.
            // The sentinel served its purpose (marking the in-flight attempt
            // so a crash mid-handler resumes — not skips — this step).
            // Leaving it would double the output count visible to callers of
            // `get_all_outputs`.
            //
            // Swallowing the error was convenient but hid a real operational
            // problem — if this delete keeps failing, `block_outputs` grows
            // unboundedly with `__in_progress__` rows that never get
            // reclaimed. A warn-log makes the leak observable without
            // failing the step (the real output is already saved — the
            // instance must advance even if the sentinel lingers).
            if let Err(err) = storage.delete_block_output_by_id(sentinel.id).await {
                tracing::warn!(
                    instance_id = %instance_id,
                    block_id = %step_def.id,
                    sentinel_id = %sentinel.id,
                    error = %err,
                    "failed to delete in-progress sentinel after step success -- leaked row"
                );
            }

            // Check for self-modify output: inject blocks into the instance.
            // Shared helper keeps injection semantics identical to the tree
            // evaluator; fast path then transitions back to Scheduled so the
            // next tick sees the newly injected steps.
            match crate::handlers::param_resolve::apply_self_modify(
                storage.as_ref(),
                instance_id,
                &block_output.output,
            )
            .await
            {
                crate::handlers::param_resolve::SelfModifyResult::Applied => {
                    crate::lifecycle::transition_claimed_instance(
                        storage.as_ref(),
                        instance_id,
                        Some(&instance.tenant_id),
                        claim_token,
                        InstanceState::Running,
                        InstanceState::Scheduled,
                        Some(clock.now()),
                    )
                    .await?;
                    Ok(StepOutcome::Deferred)
                }
                crate::handlers::param_resolve::SelfModifyResult::NotApplicable => {
                    Ok(StepOutcome::Completed)
                }
                crate::handlers::param_resolve::SelfModifyResult::Failed => Ok(StepOutcome::Failed),
            }
        }
        Err(EngineError::StepFailed {
            retryable,
            ref message,
            ref details,
            ..
        }) if retryable
            || step_def
                .retry
                .as_ref()
                .is_some_and(|policy| !policy.rules.is_empty()) =>
        {
            crate::metrics::inc(crate::metrics::STEPS_FAILED);
            // Record the failure with the circuit breaker. Retryable failures
            // count toward tripping the breaker so a consistently-failing
            // dependency eventually protects the workers from burning retries
            // on a hopeless handler.
            if retryable
                && breaker_tracked
                && let Some(cb) = handlers.circuit_breakers()
            {
                cb.record_failure(
                    &instance.tenant_id,
                    &crate::circuit_breaker::breaker_scope(&step_def.handler, &step_def.params),
                );
            }
            // Handler returned cleanly with a retryable error — the side
            // effect either didn't happen or is idempotent. Clear ONLY the
            // in-progress sentinel (by row id) so the block is eligible for
            // retry, then persist a retry marker so the attempt counter
            // advances. Deleting the whole block's outputs here previously
            // also wiped a `wait_for_input` gate-acceptance row — and since
            // the `human_input:` signal was already marked delivered, the
            // next attempt found no signal and parked the instance forever
            // (the acceptance recovery scan in `check_human_input_at` needs
            // that row to survive).
            //
            // The marker is essential: `compute_attempt` derives the next
            // attempt from the most-recent `BlockOutput`. The sentinel we
            // just deleted carried the in-flight attempt, and without a
            // replacement marker `get_block_output` would return `None` on
            // the next tick → `attempt` resets to 0 → `handle_retryable_failure`
            // never sees `attempt >= max_attempts` → the step retries forever
            // and never reaches the DLQ. This mirrors the tree path's
            // `__retry__` marker in `handlers::step_block` so retry-count
            // semantics are identical across both dispatch paths.
            //
            // Log failures rather than silently dropping them: a failed
            // delete leaks an orphan sentinel row, and a failed marker save
            // stalls the attempt counter (worst case: a few extra retries).
            if let Err(err) = storage.delete_block_output_by_id(sentinel.id).await {
                tracing::warn!(
                    instance_id = %instance_id,
                    block_id = %step_def.id,
                    error = %err,
                    "failed to delete in-progress sentinel after retryable failure -- leaked row"
                );
            }
            let retry_schedule = step_def.retry.as_ref().and_then(|policy| {
                crate::handlers::step::choose_retry(
                    policy,
                    attempt,
                    message,
                    details.as_ref(),
                    &instance.context,
                    clock.now(),
                    &mut retry_counts,
                )
            });
            let mut retry_marker = orch8_types::output::BlockOutput {
                id: uuid::Uuid::now_v7(),
                instance_id,
                block_id: step_def.id.clone(),
                output: serde_json::json!({ "_retry_marker": true, "error": message }),
                output_ref: Some("__retry__".into()),
                output_size: 0,
                attempt: u16::try_from(attempt).unwrap_or(u16::MAX),
                created_at: chrono::Utc::now(),
            };
            if let Some((_, fire_at)) = retry_schedule {
                retry_marker.output["_retry_fire_at"] = serde_json::json!(fire_at);
            }
            if !retry_counts.is_empty() {
                retry_marker.output["_retry_counts"] = serde_json::json!(retry_counts);
            }
            if let Err(err) = crate::handlers::step::persist_output(
                storage.as_ref(),
                &retry_marker,
                Some(claim_token),
            )
            .await
            {
                if matches!(err, EngineError::ClaimLost { .. }) {
                    return Err(err);
                }
                tracing::warn!(
                    instance_id = %instance_id,
                    block_id = %step_def.id,
                    error = %err,
                    "failed to save retry marker after retryable failure -- attempt counter may not advance"
                );
            }

            // If a step handler drove a pause/cancel transition mid-flight
            // (see `handle_sleep` in `handlers/builtin.rs`), the instance
            // already sits in `Paused` or `Cancelled`. Treat the
            // `Retryable` as a benign yield in that case — falling through
            // to `handle_retryable_failure` would otherwise attempt an
            // invalid `Paused->Failed` transition and error out.
            let current = storage
                .get_instance(instance_id)
                .await?
                .map_or(InstanceState::Running, |i| i.state);
            if matches!(current, InstanceState::Paused | InstanceState::Cancelled) {
                return Ok(StepOutcome::Deferred);
            }
            handle_retryable_failure(
                storage,
                instance,
                step_def,
                attempt,
                webhook_config,
                message,
                retry_schedule,
                cancel,
            )
            .await?;
            Ok(StepOutcome::Failed)
        }
        Err(e) => {
            crate::metrics::inc(crate::metrics::STEPS_FAILED);
            // Permanent failures do not trip the breaker: the dependency
            // answered and the request itself was wrong (a 400/404/410 from
            // one sequence must not black out healthy calls of the tenant).
            persist_permanent_error(
                storage.as_ref(),
                instance_id,
                &step_def.id,
                attempt,
                &e,
                claim_token,
            )
            .await?;
            // Keep the sentinel on permanent failure: the handler already ran
            // (side effects may have occurred), and the row is useful
            // forensic evidence next to the `__error__` marker. Note it no
            // longer affects scheduling — sentinels are excluded from the
            // completed-block set, and DLQ retry deletes sentinel rows
            // (`delete_sentinel_block_outputs`) so a retried instance
            // re-executes this step from scratch.

            // Permanent failure or timeout.
            let failed_event = crate::webhooks::instance_event(
                "instance.failed",
                instance_id,
                serde_json::json!({ "error": e.to_string() }),
            );
            crate::lifecycle::transition_claimed_instance_with_webhook(
                storage.as_ref(),
                instance_id,
                Some(&instance.tenant_id),
                claim_token,
                InstanceState::Running,
                InstanceState::Failed,
                None,
                webhook_config,
                &failed_event,
            )
            .await?;

            // Wake parent if this child reached a terminal Failed state via a
            // permanent step error — the tree-evaluator branches above are
            // bypassed when the step handler itself returns
            // `StepError::Permanent`.
            wake_parent_if_child(storage, instance).await;

            Ok(StepOutcome::Failed)
        }
    }
}

async fn persist_permanent_error(
    storage: &dyn StorageBackend,
    instance_id: orch8_types::ids::InstanceId,
    block_id: &orch8_types::ids::BlockId,
    attempt: u32,
    error: &EngineError,
    claim_token: chrono::DateTime<chrono::Utc>,
) -> Result<(), EngineError> {
    let output = serde_json::json!({
        "__error__": true,
        "retryable": false,
        "message": error.to_string(),
    });
    let output_size = serde_json::to_vec(&output)
        .map_or(0, |value| u32::try_from(value.len()).unwrap_or(u32::MAX));
    let marker = orch8_types::output::BlockOutput {
        id: uuid::Uuid::now_v7(),
        instance_id,
        block_id: block_id.clone(),
        output,
        output_ref: Some("__error__".into()),
        output_size,
        attempt: u16::try_from(attempt).unwrap_or(u16::MAX),
        created_at: chrono::Utc::now(),
    };
    if let Err(persist_error) =
        crate::handlers::step::persist_output(storage, &marker, Some(claim_token)).await
    {
        if matches!(persist_error, EngineError::ClaimLost { .. }) {
            return Err(persist_error);
        }
        tracing::warn!(
            %instance_id,
            %block_id,
            error = %persist_error,
            "failed to persist permanent step error evidence"
        );
    }
    Ok(())
}

/// Transition the instance to `Failed`, emit the standard `instance.failed`
/// webhook (carrying `error`/`attempts`/`block_id`), and wake the parent
/// instance if this is a child. Shared by every terminal-failure exit of
/// [`handle_retryable_failure`] — max-attempts exhausted and a `retry_if`/
/// `non_retryable_codes` denial both end here with the same payload shape.
async fn fail_retryable_instance(
    storage: &Arc<dyn StorageBackend>,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    attempt: u32,
    webhook_config: &WebhookConfig,
    message: &str,
    _cancel: &CancellationToken,
) -> Result<(), EngineError> {
    let instance_id = instance.id;
    let failed_event = crate::webhooks::instance_event(
        "instance.failed",
        instance_id,
        serde_json::json!({
            "error": message,
            "attempts": attempt,
            "block_id": step_def.id.as_str(),
        }),
    );
    crate::lifecycle::transition_claimed_instance_with_webhook(
        storage.as_ref(),
        instance_id,
        Some(&instance.tenant_id),
        instance.updated_at,
        InstanceState::Running,
        InstanceState::Failed,
        None,
        webhook_config,
        &failed_event,
    )
    .await?;

    wake_parent_if_child(storage, instance).await;

    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_retryable_failure(
    storage: &Arc<dyn StorageBackend>,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    attempt: u32,
    webhook_config: &WebhookConfig,
    message: &str,
    retry_schedule: Option<(std::time::Duration, DateTime<Utc>)>,
    cancel: &CancellationToken,
) -> Result<(), EngineError> {
    let instance_id = instance.id;
    if let Some(retry) = &step_def.retry {
        // Check if max_attempts has been exhausted.
        if retry.rules.is_empty() && attempt >= retry.max_attempts {
            warn!(
                instance_id = %instance_id,
                block_id = %step_def.id,
                attempt = attempt,
                max_attempts = retry.max_attempts,
                "max retry attempts exhausted, failing instance"
            );
            fail_retryable_instance(
                storage,
                instance,
                step_def,
                attempt,
                webhook_config,
                message,
                cancel,
            )
            .await?;
            return Ok(());
        }

        let Some((backoff, fire_at)) = retry_schedule else {
            warn!(
                instance_id = %instance_id,
                block_id = %step_def.id,
                attempt = attempt,
                message = %message,
                "retry_if / non_retryable_codes denied retry, failing instance"
            );
            fail_retryable_instance(
                storage,
                instance,
                step_def,
                attempt,
                webhook_config,
                message,
                cancel,
            )
            .await?;
            return Ok(());
        };

        crate::metrics::inc(crate::metrics::STEPS_RETRIED);

        warn!(
            instance_id = %instance_id,
            block_id = %step_def.id,
            attempt = attempt,
            max_attempts = retry.max_attempts,
            backoff_ms = backoff.as_millis(),
            message = %message,
            "retryable failure, re-scheduling with backoff"
        );

        crate::lifecycle::transition_claimed_instance(
            storage.as_ref(),
            instance_id,
            Some(&instance.tenant_id),
            instance.updated_at,
            InstanceState::Running,
            InstanceState::Scheduled,
            Some(fire_at),
        )
        .await?;
        return Ok(());
    }

    fail_without_retry_policy(storage, instance, webhook_config, message).await
}

async fn fail_without_retry_policy(
    storage: &Arc<dyn StorageBackend>,
    instance: &orch8_types::instance::TaskInstance,
    webhook_config: &WebhookConfig,
    message: &str,
) -> Result<(), EngineError> {
    let instance_id = instance.id;
    let failed_event = crate::webhooks::instance_event(
        "instance.failed",
        instance_id,
        serde_json::json!({ "error": message }),
    );
    crate::lifecycle::transition_claimed_instance_with_webhook(
        storage.as_ref(),
        instance_id,
        Some(&instance.tenant_id),
        instance.updated_at,
        InstanceState::Running,
        InstanceState::Failed,
        None,
        webhook_config,
        &failed_event,
    )
    .await?;

    // Wake parent: no retry policy -> terminal Failed.
    wake_parent_if_child(storage, instance).await;

    Ok(())
}

/// Add a retry backoff to `now`, clamping a pathological duration instead of
/// collapsing it to zero (immediate hot retry, the old fallback) or panicking
/// when the sum overflows the representable range.
///
/// `pub(crate)`: shared with the tree path (`handlers::step_block`) so both
/// dispatch paths clamp retry backoffs identically.
pub(crate) fn clamped_fire_at(now: DateTime<Utc>, backoff: std::time::Duration) -> DateTime<Utc> {
    let delta = chrono::Duration::from_std(backoff).unwrap_or(chrono::Duration::MAX);
    now.checked_add_signed(delta)
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

/// Transition the instance to `Failed` and emit an `instance.failed`
/// webhook carrying the supplied error message. Used when step-param
/// resolution (templates or credentials) fails before the handler is even
/// invoked — there is no retry policy for these malformed-params errors,
/// so the instance is failed immediately.
pub(super) async fn fail_instance_with_error(
    storage: &Arc<dyn StorageBackend>,
    instance: &orch8_types::instance::TaskInstance,
    webhook_config: &WebhookConfig,
    _cancel: &CancellationToken,
    error: &str,
) -> Result<StepOutcome, EngineError> {
    let instance_id = instance.id;
    crate::metrics::inc(crate::metrics::STEPS_FAILED);
    let failed_event = crate::webhooks::instance_event(
        "instance.failed",
        instance_id,
        serde_json::json!({ "error": error }),
    );
    crate::lifecycle::transition_claimed_instance_with_webhook(
        storage.as_ref(),
        instance_id,
        Some(&instance.tenant_id),
        instance.updated_at,
        InstanceState::Running,
        InstanceState::Failed,
        None,
        webhook_config,
        &failed_event,
    )
    .await?;

    // Wake parent: template/credential resolution failure -> terminal Failed.
    wake_parent_if_child(storage, instance).await;

    Ok(StepOutcome::Failed)
}

/// Dispatch a step to the external worker queue.
///
/// Creates a `WorkerTask` row (idempotent via `ON CONFLICT DO NOTHING`)
/// and transitions the instance to `Waiting`. The instance will be
/// re-scheduled when the worker reports completion via the API.
///
/// `resolved_params` and `step_context` must already have been through
/// template + credential resolution — external workers receive fully
/// materialised values, not raw `{{…}}` strings. The one exception is a
/// hard-placed step (hybrid): its `credentials://…` references stay
/// unresolved and are resolved on the claiming executor.
pub(super) async fn dispatch_to_external_worker(
    storage: &dyn StorageBackend,
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    prepared: crate::handlers::step_dispatch::PreparedWorkerDispatch,
    fence: &orch8_storage::worker_invocation::WorkerDispatchFence,
) -> Result<Result<StepOutcome, String>, EngineError> {
    if let Err(crate::handlers::step_dispatch::RemoteDispatchRejected(message)) =
        crate::handlers::step_dispatch::enqueue_worker_task(
            storage, instance, step_def, prepared, fence,
        )
        .await?
    {
        return Ok(Err(message));
    }

    // Transition instance Running -> Waiting so the scheduler doesn't re-claim it.
    crate::lifecycle::transition_claimed_instance(
        storage,
        instance.id,
        Some(&instance.tenant_id),
        instance.updated_at,
        InstanceState::Running,
        InstanceState::Waiting,
        None,
    )
    .await?;

    info!(
        instance_id = %instance.id,
        block_id = %step_def.id,
        handler = %step_def.handler,
        "dispatched step to external worker queue"
    );

    Ok(Ok(StepOutcome::Deferred))
}
