use std::borrow::Cow;
use std::sync::Arc;

use orch8_storage::StorageBackend;
use orch8_types::context::ExecutionContext;
use orch8_types::error::StepError;
use orch8_types::execution::ExecutionNode;
use orch8_types::ids::InstanceId;
use orch8_types::instance::TaskInstance;
use orch8_types::plugin::PluginType;
use orch8_types::sequence::StepDef;

use crate::error::EngineError;
use crate::evaluator;
use crate::externalized;
use crate::handlers::HandlerRegistry;
use crate::handlers::param_resolve::OutputsSnapshot;
use crate::handlers::step::StepExecParams;

use super::step_dispatch::{
    dispatch_plugin_with_effect, dispatch_step_to_external_worker, resolve_plugin,
    resolve_plugin_source,
};

/// Resolve context references and decode escaped application data.
async fn resolve_markers(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    ctx: ExecutionContext,
) -> Result<ExecutionContext, EngineError> {
    externalized::resolve_context_markers(storage, instance_id, ctx)
        .await
        .map_err(EngineError::Storage)
}

/// Build the context snapshot a step will see, honouring its
/// `context_access` declaration and inflating externalization markers.
/// Mirrors the fast-path logic in `scheduler.rs` so both dispatch paths
/// enforce the same policy.
pub(crate) async fn context_for_step(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    step_def: &StepDef,
) -> Result<ExecutionContext, EngineError> {
    if let Some(access) = &step_def.context_access
        && orch8_storage::externalizing::literal_payload(&instance.context.data).is_some()
    {
        let context = resolve_markers(storage, instance.id, instance.context.clone()).await?;
        return Ok(context.filtered(access));
    }
    let filtered = match &step_def.context_access {
        Some(access) => instance.context.filtered(access),
        None => instance.context.clone(),
    };
    resolve_markers(storage, instance.id, filtered).await
}

/// Decision produced by [`breaker_preflight_at`], shared by the tree-evaluator
/// (`execute_step_node`) and fast-path (`scheduler::step_exec`) dispatch sites
/// so the open-breaker behaviour cannot drift between them.
// `Proceed` carries a `Cow<StepDef>` (large when owned) and `Defer` is tiny —
// but the value is constructed and matched immediately, never stored in a
// collection, so the variant-size delta is irrelevant and boxing would only
// add an allocation to the hot path.
#[allow(clippy::large_enum_variant)]
pub(crate) enum BreakerDecision<'a> {
    /// Dispatch using this step def — the original (`Borrowed`) or a
    /// fallback-handler-swapped copy (`Owned`).
    Proceed(Cow<'a, StepDef>),
    /// Primary breaker (and any fallback) is open; defer the instance until
    /// `fire_at`. The caller applies the state transition appropriate to its
    /// path (node-aware vs instance-level) — this function performs no writes.
    Defer {
        fire_at: chrono::DateTime<chrono::Utc>,
    },
}

/// Circuit-breaker pre-flight, run before the dispatch fork so it applies
/// uniformly across every handler kind. Pure decision logic with no storage
/// writes: when the primary handler's breaker is Open, prefer the configured
/// `fallback_handler`, else defer for the cooldown window. Skipped for
/// untracked (pure control-flow) handlers and when no breaker registry is wired.
pub(crate) fn breaker_preflight_at<'a>(
    handlers: &HandlerRegistry,
    instance_id: InstanceId,
    tenant_id: &orch8_types::ids::TenantId,
    step_def: &'a StepDef,
    now: chrono::DateTime<chrono::Utc>,
) -> BreakerDecision<'a> {
    let tracked = crate::circuit_breaker::is_breaker_tracked(&step_def.handler);
    let Some(cb) = handlers.circuit_breakers().filter(|_| tracked) else {
        return BreakerDecision::Proceed(Cow::Borrowed(step_def));
    };
    let scope = crate::circuit_breaker::breaker_scope(&step_def.handler, &step_def.params);
    let Err(remaining_secs) = cb.check(tenant_id, &scope) else {
        return BreakerDecision::Proceed(Cow::Borrowed(step_def));
    };

    // Primary is Open. Prefer `fallback_handler`; defer only when no fallback
    // is configured or the fallback's own breaker is also Open.
    let Some(fb) = step_def.fallback_handler.as_deref() else {
        #[allow(clippy::cast_possible_wrap)]
        let fire_at = now + chrono::Duration::seconds(remaining_secs as i64);
        tracing::debug!(
            instance_id = %instance_id,
            handler = %step_def.handler,
            remaining_secs,
            "circuit breaker open, deferring instance"
        );
        return BreakerDecision::Defer { fire_at };
    };

    // Re-check the fallback's breaker. Skip-listed fallbacks bypass the check.
    let fb_remaining_open = if crate::circuit_breaker::is_breaker_tracked(fb) {
        cb.check(
            tenant_id,
            &crate::circuit_breaker::breaker_scope(fb, &step_def.params),
        )
        .err()
    } else {
        None
    };
    if let Some(fb_rem) = fb_remaining_open {
        let defer_secs = remaining_secs.max(fb_rem);
        #[allow(clippy::cast_possible_wrap)]
        let fire_at = now + chrono::Duration::seconds(defer_secs as i64);
        tracing::debug!(
            instance_id = %instance_id,
            primary = %step_def.handler,
            fallback = %fb,
            remaining_secs = defer_secs,
            "both primary and fallback circuit breakers open, deferring instance"
        );
        return BreakerDecision::Defer { fire_at };
    }
    tracing::debug!(
        instance_id = %instance_id,
        primary = %step_def.handler,
        fallback = %fb,
        "primary circuit breaker open, dispatching fallback"
    );
    let mut cloned = step_def.clone();
    cloned.handler = fb.to_string();
    BreakerDecision::Proceed(Cow::Owned(cloned))
}

/// The fully-resolved inputs a step needs before dispatch, produced once by
/// [`prepare_step`] and shared by both dispatch sites.
pub(crate) struct PreparedStep {
    /// Context snapshot honouring `context_access` + inflated markers.
    pub step_context: ExecutionContext,
    /// Params with `{{templates}}` and `credentials://` refs fully expanded.
    pub resolved_params: serde_json::Value,
    /// Cache key with its template (if any) resolved.
    pub resolved_cache_key: Option<String>,
    /// The templated params referenced `credentials://` material (resolved
    /// into `resolved_params` unless `credentials_deferred`). Such a step is
    /// never handed to a browser.
    pub carries_credentials: bool,
    /// The `credentials://` references were left in `resolved_params` for
    /// the remote executor that claims the step (hybrid placement, see
    /// [`crate::step_placement::defers_credentials`]).
    pub credentials_deferred: bool,
}

impl PreparedStep {
    /// Resolve credentials that [`prepare_step`] deferred, when the step
    /// turns out not to be dispatched by hard placement after all (e.g. a
    /// circuit breaker swapped in a fallback handler that runs in-process).
    /// No-op when nothing was deferred.
    pub(crate) async fn resolve_deferred_credentials(
        &mut self,
        storage: &dyn StorageBackend,
        instance: &TaskInstance,
        claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), PrepareError> {
        if !self.credentials_deferred {
            return Ok(());
        }
        crate::credentials::resolve_claimed_in_value(
            storage,
            &instance.tenant_id,
            crate::control::ExecutionClaim {
                instance_id: instance.id,
                token: claim_token,
            },
            &mut self.resolved_params,
        )
        .await
        .map_err(PrepareError::from)?;
        self.credentials_deferred = false;
        Ok(())
    }
}

/// Why [`prepare_step`] could not produce a [`PreparedStep`].
pub(crate) enum PrepareError {
    /// Infrastructure or ownership error during preparation — propagate to
    /// scheduler recovery instead of failing this node.
    Infra(EngineError),
    /// A user template failed to resolve — fail the step.
    Template(EngineError),
    /// A `credentials://` ref failed to resolve — fail the step.
    Credential(StepError),
    /// The step breaks the sub-tenant sandbox ([`crate::embed_sandbox`]) —
    /// fail the step without dispatching it.
    Sandbox(String),
}

impl From<crate::credentials::ClaimedResolutionError> for PrepareError {
    fn from(error: crate::credentials::ClaimedResolutionError) -> Self {
        match error {
            crate::credentials::ClaimedResolutionError::Infrastructure(error) => Self::Infra(error),
            crate::credentials::ClaimedResolutionError::Credential(error) => {
                Self::Credential(error)
            }
        }
    }
}

impl PrepareError {
    /// Human-readable message for the `fail_*` paths that record a reason.
    pub(crate) fn fail_message(&self) -> String {
        match self {
            Self::Infra(e) | Self::Template(e) => e.to_string(),
            Self::Credential(e) => e.to_string(),
            Self::Sandbox(message) => message.clone(),
        }
    }
}

/// Resolve everything a step needs before dispatch — context snapshot, then
/// `{{templates}}`, then `credentials://` refs, then the cache key — in the
/// exact order both dispatch paths require.
///
/// `defer_credentials` (from [`crate::step_placement::defers_credentials`])
/// leaves `credentials://` references unresolved: the step is hard-placed on
/// remote executors, which resolve them locally.
///
/// Shared by the tree-evaluator (`execute_step_node`) and the fast-path
/// (`scheduler::step_exec`) so the resolution order and failure logging cannot
/// drift. The caller maps [`PrepareError`] to its own fail action (node-level
/// vs instance-level); the diagnostic logging happens here, once.
pub(crate) async fn prepare_step(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    step_def: &StepDef,
    outputs: &OutputsSnapshot,
    defer_credentials: bool,
    sandbox: &crate::embed_sandbox::SandboxPolicy,
    claim_token: chrono::DateTime<chrono::Utc>,
) -> Result<PreparedStep, PrepareError> {
    let claim = crate::control::ExecutionClaim {
        instance_id: instance.id,
        token: claim_token,
    };
    claim
        .verify(storage, &instance.tenant_id)
        .await
        .map_err(PrepareError::Infra)?;
    // Context snapshot — reads only `instance.context` + `context_access`, so
    // it is built before template resolution. An error here is infrastructural.
    let step_context = context_for_step(storage, instance, step_def)
        .await
        .map_err(PrepareError::Infra)?;

    // Templates first: an author can write `{{context.data.cred_id}}` that
    // resolves to a `credentials://…` ref the next pass then substitutes.
    let templates = if step_def.handler == "asl_wait" {
        // The scheduler resolves the wait argument only when choosing the durable deadline.
        Ok(serde_json::json!({}))
    } else {
        super::param_resolve::resolve_templates_in_params(
            storage,
            instance,
            &step_context,
            &step_def.params,
            outputs,
        )
        .await
    };
    claim
        .verify(storage, &instance.tenant_id)
        .await
        .map_err(PrepareError::Infra)?;
    let mut resolved_params = match templates {
        Ok(p) => p,
        Err(tpl_err) => {
            tracing::error!(
                instance_id = %instance.id,
                block_id = %step_def.id,
                error = %tpl_err,
                "failed to resolve templates for step"
            );
            return Err(PrepareError::Template(tpl_err));
        }
    };

    let carries_credentials = orch8_types::worker::contains_credential_reference(&resolved_params);

    // Sub-tenant sandbox: a sequence authored by an embedded end customer may
    // only run allowlisted handlers and never resolves credentials. Checked on
    // the *resolved* params (a template can mint a `credentials://` ref) and
    // before any credential is expanded, whatever the stored sequence says.
    let sandboxed = crate::embed_sandbox::is_sandboxed(storage, instance)
        .await
        .map_err(PrepareError::Infra)?;
    claim
        .verify(storage, &instance.tenant_id)
        .await
        .map_err(PrepareError::Infra)?;
    if sandboxed
        && let Err(reason) = crate::embed_sandbox::check_step(step_def, &resolved_params, sandbox)
    {
        tracing::warn!(
            instance_id = %instance.id,
            block_id = %step_def.id,
            reason = %reason,
            "embed sandbox denied step"
        );
        return Err(PrepareError::Sandbox(reason));
    }

    // Credentials next: every dispatch target sees expanded params without
    // needing the credential registry. Missing/disabled/cross-tenant refs fail.
    // Hard-placed steps keep the references for the executor instead.
    let credentials_deferred = defer_credentials && carries_credentials;
    if !credentials_deferred
        && carries_credentials
        && let Err(error) = crate::credentials::resolve_claimed_in_value(
            storage,
            &instance.tenant_id,
            claim,
            &mut resolved_params,
        )
        .await
    {
        let error = PrepareError::from(error);
        if let PrepareError::Credential(ref step_error) = error {
            tracing::warn!(instance_id = %instance.id, block_id = %step_def.id,
                    error = ?step_error, "failed to resolve credentials for step");
        }
        return Err(error);
    }
    claim
        .verify(storage, &instance.tenant_id)
        .await
        .map_err(PrepareError::Infra)?;

    // Cache key template (never fails — falls back to the literal key).
    let resolved_cache_key = step_def.cache_key.as_ref().map(|ck| {
        if crate::template::contains_template(&serde_json::Value::String(ck.clone())) {
            let wrapped = serde_json::Value::String(ck.clone());
            match crate::template::resolve(&wrapped, &step_context, &serde_json::json!({})) {
                Ok(serde_json::Value::String(s)) => s,
                _ => ck.clone(),
            }
        } else {
            ck.clone()
        }
    });

    Ok(PreparedStep {
        step_context,
        resolved_params,
        resolved_cache_key,
        carries_credentials,
        credentials_deferred,
    })
}

/// Execute a step node within the execution tree.
/// Returns `true` if the instance has more work (should re-schedule).
#[allow(clippy::too_many_lines)]
pub async fn execute_step_node(
    storage: &Arc<dyn StorageBackend>,
    handlers: &HandlerRegistry,
    instance: &TaskInstance,
    node: &ExecutionNode,
    step_def: &StepDef,
    outputs: &OutputsSnapshot,
) -> Result<bool, EngineError> {
    let clock = orch8_types::clock::SharedClock::default();
    execute_step_node_with_clock(
        storage,
        handlers,
        instance,
        node,
        step_def,
        outputs,
        &clock,
        instance.claimed_at.unwrap_or(instance.updated_at),
        None,
    )
    .await
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(crate) async fn execute_step_node_with_clock(
    storage: &Arc<dyn StorageBackend>,
    handlers: &HandlerRegistry,
    instance: &TaskInstance,
    node: &ExecutionNode,
    step_def: &StepDef,
    outputs: &OutputsSnapshot,
    clock: &orch8_types::clock::SharedClock,
    claim_token: chrono::DateTime<chrono::Utc>,
    pending_deferrals: Option<&super::step_deferral::PendingStepDeferrals>,
) -> Result<bool, EngineError> {
    let local_only = handlers.requires_local_dispatch(&instance.tenant_id);
    let dispatch_fence = if local_only
        && (step_def.wait_for_input.is_none() || instance.context.runtime.run_id.is_none())
    {
        None
    } else {
        super::step_dispatch::prepare_dispatch_fence(
            storage.as_ref(),
            instance,
            step_def,
            claim_token,
            &orch8_storage::worker_invocation::WorkerDispatchSelection::Tree { node_id: node.id },
        )
        .await?
    };

    // Conditional guard: if `when` is set, evaluate the expression against
    // the current context + outputs. Skip the step entirely if falsy. Strict
    // evaluation: a guard that fails to *parse* is a malformed step
    // definition, not a falsy condition — fail the node (M7), mirroring the
    // template/credential failure handling below and the flat path's
    // `fail_instance_with_error`, instead of silently skipping.
    if let Some(ref when_expr) = step_def.when {
        let outputs_val = outputs.get(storage.as_ref(), instance.id).await?;
        match crate::expression::evaluate_condition_strict(
            when_expr,
            &instance.context,
            outputs_val,
        ) {
            Ok(true) => {}
            Ok(false) => {
                evaluator::persist_node_state(
                    storage.as_ref(),
                    node,
                    orch8_types::execution::NodeState::Skipped,
                    Some(claim_token),
                )
                .await?;
                return Ok(true);
            }
            Err(e) => {
                tracing::warn!(
                    instance_id = %instance.id,
                    block_id = %step_def.id,
                    when = %when_expr,
                    error = %e,
                    "when guard failed to parse, failing node"
                );
                evaluator::persist_node_state(
                    storage.as_ref(),
                    node,
                    orch8_types::execution::NodeState::Failed,
                    Some(claim_token),
                )
                .await?;
                return Ok(false);
            }
        }
    }

    // Shared step preamble (delay → send_window → rate limit), the same
    // checks the flat path runs in `scheduler::step_exec`. Previously the
    // tree path skipped them entirely, so one composite anywhere in a
    // sequence silently disabled every step's delay/window/rate limit. On
    // deferral the node stays Running. Evaluation skips it while other
    // branches progress, then parks the instance at the earliest deadline.
    let control = crate::control::ClaimedControl::new(storage.as_ref(), instance.id, claim_token);
    if let Some(fire_at) =
        crate::scheduler::step_preamble_deferral(&control, instance, step_def, clock, outputs)
            .await?
    {
        super::step_deferral::defer_step(
            storage.as_ref(),
            instance,
            node.id,
            claim_token,
            super::step_deferral::StepDeferral::WakeAt(fire_at),
            pending_deferrals,
        )
        .await?;
        return Ok(false);
    }

    // Human-in-the-loop: if this step has `wait_for_input`, check for a
    // matching signal before running the handler. If no signal exists yet,
    // set the node to Waiting so the tree evaluator transitions the instance
    // to Waiting state. When the signal arrives, process_signalled_instances
    // transitions the instance back to Scheduled, and the next evaluator pass
    // finds the signal and completes the node.
    if let Some(ref human_def) = step_def.wait_for_input {
        // A gate that already timed out and escalated during this activation
        // is finished: its escalation marker is the step's output, exactly as
        // the flat path skips the step once that marker exists. Re-checking
        // the gate would find the timeout still expired and escalate again on
        // every pass (L3-02 made the Waiting sweep wake such instances).
        if human_def.escalation_handler.is_some()
            && let Some(latest) = storage.get_block_output(instance.id, &step_def.id).await?
            && latest.output.get("_escalated").is_some()
            && node
                .started_at
                .is_none_or(|started| latest.created_at >= started)
        {
            evaluator::persist_node_state(
                storage.as_ref(),
                node,
                orch8_types::execution::NodeState::Completed,
                Some(claim_token),
            )
            .await?;
            return Ok(true);
        }
        // Evaluate the gate against this node's own start time. The shared
        // `current_step_started_at` runtime field is a single slot that
        // parallel branches overwrite, and at claim time it may still carry a
        // previous step's stamp — either way the timeout baseline would be
        // wrong for this node.
        let mut gate_instance = instance.clone();
        gate_instance.context.runtime.current_step = Some(step_def.id.clone());
        gate_instance.context.runtime.current_step_started_at =
            node.started_at.or(instance.context.runtime.started_at);
        // Node timestamps survive loop/retry resets and cannot identify an
        // activation. The native token rotates on reset and remains stable
        // across claims of the same parked gate.
        let activation = match dispatch_fence.as_ref().map(|fence| &fence.target) {
            Some(orch8_storage::worker_invocation::WorkerDispatchTarget::Tree {
                node_id,
                activation_id,
            }) if *node_id == node.id => format!("{}:{activation_id}", node.id),
            // Explicit legacy helpers without a run do not register typed
            // awaits; retain their historical gate behavior.
            None if instance.context.runtime.run_id.is_none() => format!(
                "{}:{}",
                node.id,
                node.started_at
                    .map(|at| at.timestamp_micros())
                    .unwrap_or_default()
            ),
            _ => {
                return Err(EngineError::ClaimLost {
                    instance_id: instance.id,
                });
            }
        };
        gate_instance.metadata[crate::durable_await::ACTIVATION_KEY] =
            serde_json::json!(activation);
        let deferred = crate::scheduler::check_human_input_at_with_claim(
            storage.as_ref(),
            &gate_instance,
            step_def,
            human_def,
            clock.now(),
            claim_token,
        )
        .await?;
        if deferred {
            if human_def.escalation_handler.is_some()
                && let Some(wait) = storage
                    .get_current_await(&instance.tenant_id, instance.id, &step_def.id)
                    .await?
                && wait.status == orch8_types::await_record::AwaitStatus::TimedOut
            {
                // Durable timeout committed the completion with its output.
                return Ok(true);
            }
            // `wait_for_event` steps must register their event wait BEFORE
            // parking — the handler only runs after the gate is satisfied.
            let registration_control =
                crate::control::ClaimedControl::new(storage.as_ref(), instance.id, claim_token);
            crate::event_correlation::register_before_park_with_control(
                storage,
                &registration_control,
                instance,
                step_def,
            )
            .await?;
            // Record which step the instance is waiting on so the mobile
            // notifier (and approvals API) can identify it. Stamp only on the
            // first entry — re-stamping on every evaluator pass would reset
            // the wait_for_input timeout baseline used by the deadline sweep.
            let control =
                crate::control::ClaimedControl::new(storage.as_ref(), instance.id, claim_token);
            if let Some(mut inst) = storage.get_instance(instance.id).await?
                && inst.context.runtime.current_step.as_ref() != Some(&step_def.id)
            {
                // CAS against the `updated_at` we just read: a concurrent
                // evaluator pass (e.g. a parallel branch) may stamp the same
                // instance, and a blind full-document replace would silently
                // drop one of the two updates. On contention, retry the
                // read-mutate-write exactly once. If the retry also loses,
                // proceed — the stamp is best-effort telemetry for the
                // notifier and approvals API, never worth failing the step.
                let stamped_at = node.started_at.unwrap_or_else(|| clock.now());
                let expected_updated_at = inst.updated_at;
                inst.context.runtime.current_step = Some(step_def.id.clone());
                inst.context.runtime.current_step_started_at = Some(stamped_at);
                if !crate::control::ExecutionControl::update_instance_context_cas(
                    &control,
                    instance.id,
                    &inst.context,
                    expected_updated_at,
                )
                .await?
                {
                    let retry_landed = match storage.get_instance(instance.id).await? {
                        Some(mut fresh)
                            if fresh.context.runtime.current_step.as_ref()
                                != Some(&step_def.id) =>
                        {
                            let expected_updated_at = fresh.updated_at;
                            fresh.context.runtime.current_step = Some(step_def.id.clone());
                            fresh.context.runtime.current_step_started_at = Some(stamped_at);
                            crate::control::ExecutionControl::update_instance_context_cas(
                                &control,
                                instance.id,
                                &fresh.context,
                                expected_updated_at,
                            )
                            .await?
                        }
                        // Instance gone, or a concurrent writer already
                        // stamped this step — either way nothing to do.
                        _ => true,
                    };
                    if !retry_landed {
                        tracing::warn!(
                            instance_id = %instance.id,
                            block_id = %step_def.id,
                            "lost CAS race stamping current_step; proceeding without the stamp"
                        );
                    }
                }
            }
            // No signal yet — set node to Waiting so the instance transitions
            // to Waiting state and process_signalled_instances can wake it.
            evaluator::persist_node_state(
                storage.as_ref(),
                node,
                orch8_types::execution::NodeState::Waiting,
                Some(claim_token),
            )
            .await?;
            return Ok(true);
        }
        // Signal accepted — fall through to run the handler.
    }

    // Determine attempt number from previous output for this block. Mirrors
    // the fast-path logic in `scheduler::step_exec` so retry-count semantics
    // (and any memoisation keyed on `(instance_id, block_id, attempt)`) are
    // identical across both dispatch sites.
    let attempt =
        super::param_resolve::compute_attempt(storage.as_ref(), instance.id, &step_def.id).await?;
    let mut retry_counts = super::step::read_retry_counts(
        storage.as_ref(),
        instance.id,
        &step_def.id,
        step_def.retry.as_ref(),
    )
    .await?;

    // Resolve context snapshot + templates + credentials + cache key (shared
    // with the fast path). Template/credential failures fail this *node*;
    // infrastructural errors propagate.
    let defer_credentials = !local_only
        && crate::step_placement::defers_credentials(storage.as_ref(), instance, step_def).await?;
    let mut prepared = match prepare_step(
        storage.as_ref(),
        instance,
        step_def,
        outputs,
        defer_credentials,
        handlers.embed_sandbox(),
        claim_token,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(PrepareError::Infra(e)) => return Err(e),
        Err(_) => {
            evaluator::persist_node_state(
                storage.as_ref(),
                node,
                orch8_types::execution::NodeState::Failed,
                Some(claim_token),
            )
            .await?;
            return Ok(false);
        }
    };

    // Each dispatch branch below ends in `return`, so we can *move*
    // `resolved_params` and `step_context` into the branch that matches —
    // later branches are unreachable from that point. The clone calls were
    // defensive but redundant and measurable on the step hot path.

    // Circuit breaker pre-flight (shared with the fast path). On an Open
    // breaker, defer the instance back to `Scheduled` with a `fire_at` of now +
    // remaining cooldown so the tick loop stops churning on it. The node stays
    // `Running`; when the evaluator re-enters after cooldown, the breaker is
    // HalfOpen and the next attempt probes the handler.
    let cb_step_def: Cow<'_, StepDef> = match breaker_preflight_at(
        handlers,
        instance.id,
        &instance.tenant_id,
        step_def,
        clock.now(),
    ) {
        BreakerDecision::Proceed(cow) => cow,
        BreakerDecision::Defer { fire_at } => {
            super::step_deferral::defer_step(
                storage.as_ref(),
                instance,
                node.id,
                claim_token,
                super::step_deferral::StepDeferral::WakeAt(fire_at),
                pending_deferrals,
            )
            .await?;
            return Ok(false);
        }
    };
    // Shadow `step_def` so the rest of dispatch transparently sees the
    // fallback-swapped version (if any). `cb_step_def` owns the borrow.
    let step_def = cb_step_def.as_ref();
    let breaker_tracked = crate::circuit_breaker::is_breaker_tracked(&step_def.handler);

    // A fallback handler may not be hard-placed: resolve anything deferred.
    if prepared.credentials_deferred
        && !crate::step_placement::defers_credentials(storage.as_ref(), instance, step_def).await?
    {
        match prepared
            .resolve_deferred_credentials(storage.as_ref(), instance, claim_token)
            .await
        {
            Ok(()) => {}
            Err(PrepareError::Infra(error)) => return Err(error),
            Err(_) => {
                evaluator::persist_node_state(
                    storage.as_ref(),
                    node,
                    orch8_types::execution::NodeState::Failed,
                    Some(claim_token),
                )
                .await?;
                return Ok(false);
            }
        }
    }
    let PreparedStep {
        step_context,
        resolved_params,
        resolved_cache_key,
        carries_credentials,
        credentials_deferred: _,
    } = prepared;

    // If the handler is an ActivePieces sidecar call, dispatch via HTTP to the
    // Node worker. No plugin-registry lookup needed — the endpoint is a single
    // env-configured sidecar, and piece/action names live in the handler string.
    let plugin_kind = super::PluginKind::detect(&step_def.handler);
    if local_only && plugin_kind.is_some() {
        return Err(EngineError::InvalidConfig(
            "catalog plugin execution needs scoped provenance".into(),
        ));
    }
    if plugin_kind == Some(super::PluginKind::ActivePieces) {
        let handler_name = step_def.handler.clone();
        return dispatch_plugin(
            storage,
            instance,
            node,
            step_def,
            resolved_params,
            step_context,
            attempt,
            claim_token,
            move |ctx| async move { super::activepieces::handle_ap(ctx, &handler_name).await },
        )
        .await;
    }

    // If the handler is a gRPC plugin, resolve via the plugin registry then dispatch.
    if plugin_kind == Some(super::PluginKind::Grpc) {
        let Some(endpoint) = resolve_plugin_source(
            storage.as_ref(),
            &instance.tenant_id,
            &step_def.handler,
            PluginType::Grpc,
        )
        .await
        else {
            tracing::warn!(
                instance_id = %instance.id,
                handler = %step_def.handler,
                "gRPC plugin not registered; failing node (raw-endpoint fallback is disabled)"
            );
            evaluator::persist_node_state(
                storage.as_ref(),
                node,
                orch8_types::execution::NodeState::Failed,
                Some(claim_token),
            )
            .await?;
            return Ok(false);
        };
        // Inject the resolved endpoint into params BEFORE dispatch so both
        // the effect guard (which hashes params for idempotency) and the
        // handler see the mutated value — preserved from the pre-refactor
        // branch, which mutated params before `begin_effect_guard`.
        let mut params = resolved_params;
        params["_grpc_endpoint"] = serde_json::Value::String(endpoint);
        return dispatch_plugin(
            storage,
            instance,
            node,
            step_def,
            params,
            step_context,
            attempt,
            claim_token,
            super::grpc_plugin::handle_grpc_plugin,
        )
        .await;
    }

    // If the handler is a WASM plugin, resolve via the plugin registry then dispatch.
    if plugin_kind == Some(super::PluginKind::Wasm)
        && let Some(plugin_name) = super::wasm_plugin::parse_plugin_name(&step_def.handler)
    {
        // SECURITY: WASM source MUST come from the plugin registry — which
        // is the only place an operator has curated and validated the
        // filesystem path. Previously this code fell back to the raw
        // handler string (`plugin_name`) when the registry had no entry,
        // turning `wasm://../../etc/passwd` or `wasm:///abs/path/evil.wasm`
        // into a direct `Module::from_file` call — arbitrary-file-read /
        // arbitrary-code-execute surface for anyone who can submit a
        // sequence definition. Fail closed: no registry row → fail the
        // node with a permanent error.
        let Some(plugin) = resolve_plugin(
            storage.as_ref(),
            &instance.tenant_id,
            plugin_name,
            PluginType::Wasm,
        )
        .await
        else {
            tracing::warn!(
                instance_id = %instance.id,
                plugin = %plugin_name,
                "wasm plugin not registered; failing node (raw-path fallback is disabled)"
            );
            evaluator::persist_node_state(
                storage.as_ref(),
                node,
                orch8_types::execution::NodeState::Failed,
                Some(claim_token),
            )
            .await?;
            return Ok(false);
        };
        return dispatch_plugin(
            storage,
            instance,
            node,
            step_def,
            resolved_params,
            step_context,
            attempt,
            claim_token,
            move |ctx| async move {
                super::wasm_plugin::handle_registered_wasm_plugin(ctx, &plugin).await
            },
        )
        .await;
    }

    // If the handler is not registered in-process — or the step is placed on
    // specific remote runtimes (`$runtime.runtime_id`, or kinds excluding
    // `server`) — dispatch to the external worker queue.
    //
    // Step/sequence placement and tenant placement policies compile into
    // `$runtime` first; hard placement (region, labels, residency) always
    // goes to the worker queue so the claim predicate enforces it.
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
                super::step_dispatch::record_remote_dispatch_rejection(
                    storage.as_ref(),
                    instance,
                    step_def,
                    attempt,
                    &message,
                )
                .await;
                evaluator::persist_node_state(
                    storage.as_ref(),
                    node,
                    orch8_types::execution::NodeState::Failed,
                    Some(claim_token),
                )
                .await?;
                return Ok(false);
            }
        }
    };
    let placed_remotely = hard_placed
        || orch8_types::worker::peek_runtime_requirements(&resolved_params)
            .is_ok_and(|requirements| requirements.is_remote_placement());
    if !local_only && (imported_worker || placed_remotely || !handlers.contains(&step_def.handler))
    {
        return dispatch_step_to_external_worker(
            storage.as_ref(),
            instance,
            node,
            step_def,
            resolved_params,
            step_context,
            attempt,
            carries_credentials,
            dispatch_fence.as_ref().ok_or(EngineError::ClaimLost {
                instance_id: instance.id,
            })?,
        )
        .await;
    }

    let exec_params = StepExecParams {
        claim_token: Some(claim_token),
        instance_id: instance.id,
        tenant_id: instance.tenant_id.clone(),
        block_id: step_def.id.clone(),
        handler_name: step_def.handler.clone(),
        params: resolved_params,
        context: step_context,
        attempt,
        timeout: step_def.timeout,
        externalize_threshold: 0, // Tree evaluator does not externalize (no config available)
        wait_for_input: step_def.wait_for_input.clone(),
        cache_key: resolved_cache_key,
        output_schema: step_def.output_schema.clone(),
    };

    let result = crate::handlers::step::execute_step(storage, handlers, exec_params)
        .await
        .map_err(|e| e.normalize_timeout_as_retryable(instance.id));
    if matches!(result, Err(EngineError::StepFailed { .. }))
        && storage.has_deferred_cancel(instance.id).await?
        && storage
            .get_execution_tree(instance.id)
            .await?
            .iter()
            .any(|current| {
                current.id == node.id
                    && current.state == orch8_types::execution::NodeState::Cancelled
            })
    {
        // A scoped cancel leaves the instance claim active while protected
        // work drains. An interrupted handler must preserve its cancelled node.
        return Ok(true);
    }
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
        Ok(output) => {
            if breaker_tracked && let Some(cb) = handlers.circuit_breakers() {
                cb.record_success(
                    &instance.tenant_id,
                    &crate::circuit_breaker::breaker_scope(&step_def.handler, &step_def.params),
                );
            }
            // Check for self-modify output: inject blocks into the instance.
            // Shared helper keeps block-injection semantics identical to the
            // fast-path dispatch in `scheduler::step_exec`.
            match super::param_resolve::apply_self_modify(storage.as_ref(), instance.id, &output)
                .await
            {
                super::param_resolve::SelfModifyResult::Applied
                | super::param_resolve::SelfModifyResult::NotApplicable => {
                    evaluator::persist_node_state(
                        storage.as_ref(),
                        node,
                        orch8_types::execution::NodeState::Completed,
                        Some(claim_token),
                    )
                    .await?;
                    Ok(true)
                }
                super::param_resolve::SelfModifyResult::Failed => {
                    evaluator::persist_node_state(
                        storage.as_ref(),
                        node,
                        orch8_types::execution::NodeState::Failed,
                        Some(claim_token),
                    )
                    .await?;
                    Ok(false)
                }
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
            if retryable
                && breaker_tracked
                && let Some(cb) = handlers.circuit_breakers()
            {
                cb.record_failure(
                    &instance.tenant_id,
                    &crate::circuit_breaker::breaker_scope(&step_def.handler, &step_def.params),
                );
            }
            // Previously this arm left the node Running and returned Ok,
            // which caused the evaluator's `find_running_step` to re-pick
            // the same node every iteration within the current tick — a
            // hot loop that ignored both the retry policy's `max_attempts`
            // and any configured backoff. Mirror the fast-path semantics
            // in `scheduler::step_exec::handle_retryable_failure`: honour
            // `max_attempts` and re-schedule the instance with backoff so
            // the next attempt only runs after the configured delay.
            //
            // To make the attempt counter advance across retries, persist
            // a retry marker `BlockOutput`. `compute_attempt` derives the
            // next attempt number from the most-recent output, so without
            // a marker the count would reset to 0 each tick. The marker
            // carries the numeric attempt of the *just-failed* try; the
            // next `compute_attempt` call returns `attempt + 1`.
            // A sibling may wake the instance before this retry is due.
            // Persist this step's deadline with its retry evidence.
            let retry_schedule = step_def.retry.as_ref().and_then(|policy| {
                super::step::choose_retry(
                    policy,
                    attempt,
                    message,
                    details.as_ref(),
                    &instance.context,
                    clock.now(),
                    &mut retry_counts,
                )
            });
            let mut marker = orch8_types::output::BlockOutput {
                id: uuid::Uuid::now_v7(),
                instance_id: instance.id,
                block_id: step_def.id.clone(),
                output: serde_json::json!({
                    "_retry_marker": true,
                    "error": message,
                    "error_code": super::step::workflow_error_name(details.as_ref()),
                }),
                output_ref: Some("__retry__".into()),
                output_size: 0,
                attempt: u16::try_from(attempt).unwrap_or(u16::MAX),
                created_at: chrono::Utc::now(),
            };
            if let Some((_, fire_at)) = retry_schedule {
                marker.output["_retry_fire_at"] = serde_json::json!(fire_at);
            }
            if !retry_counts.is_empty() {
                marker.output["_retry_counts"] = serde_json::json!(retry_counts);
            }
            // Marker-save failures are non-fatal — worst case the attempt
            // counter stalls and the handler retries more times than
            // `max_attempts` allows. Prefer logging over surfacing an error
            // that would abort the whole tick and leave the instance in
            // Running with a half-applied retry decision.
            if let Err(e) =
                super::step::persist_output(storage.as_ref(), &marker, Some(claim_token)).await
            {
                if matches!(e, EngineError::ClaimLost { .. }) {
                    return Err(e);
                }
                tracing::warn!(
                    instance_id = %instance.id,
                    block_id = %step_def.id,
                    error = %e,
                    "tree path: failed to save retry marker; attempt counter may not advance"
                );
            }

            if let Some(retry) = &step_def.retry {
                if retry.rules.is_empty() && attempt >= retry.max_attempts {
                    tracing::warn!(
                        instance_id = %instance.id,
                        block_id = %step_def.id,
                        attempt,
                        max_attempts = retry.max_attempts,
                        message = %message,
                        "tree path: max retry attempts exhausted, failing node"
                    );
                    evaluator::persist_node_state(
                        storage.as_ref(),
                        node,
                        orch8_types::execution::NodeState::Failed,
                        Some(claim_token),
                    )
                    .await?;
                    return Ok(false);
                }
                let Some((backoff, fire_at)) = retry_schedule else {
                    tracing::warn!(
                        instance_id = %instance.id,
                        block_id = %step_def.id,
                        attempt,
                        message = %message,
                        "tree path: retry_if / non_retryable_codes denied retry, failing node"
                    );
                    evaluator::persist_node_state(
                        storage.as_ref(),
                        node,
                        orch8_types::execution::NodeState::Failed,
                        Some(claim_token),
                    )
                    .await?;
                    return Ok(false);
                };
                tracing::warn!(
                    instance_id = %instance.id,
                    block_id = %step_def.id,
                    attempt,
                    max_attempts = retry.max_attempts,
                    backoff_ms = backoff.as_millis(),
                    message = %message,
                    "tree path: retryable failure, re-scheduling instance with backoff"
                );
                super::step_deferral::defer_step(
                    storage.as_ref(),
                    instance,
                    node.id,
                    claim_token,
                    super::step_deferral::StepDeferral::RetryAt(fire_at),
                    pending_deferrals,
                )
                .await?;
                // Other runnable branches may still proceed in this
                // evaluation; this leaf resumes no earlier than `fire_at`.
                return Ok(false);
            }

            // No retry policy — treat a retryable failure as a permanent
            // node failure. Mirrors the fast-path fall-through in
            // `handle_retryable_failure` (line ~893) but at node granularity
            // since tree leaves fail individually without taking down the
            // whole instance unless the parent escalates.
            tracing::warn!(
                instance_id = %instance.id,
                block_id = %step_def.id,
                message = %message,
                "tree path: retryable failure with no retry policy, failing node"
            );
            evaluator::persist_node_state(
                storage.as_ref(),
                node,
                orch8_types::execution::NodeState::Failed,
                Some(claim_token),
            )
            .await?;
            Ok(false)
        }
        Err(
            error @ (EngineError::StepFailed {
                retryable: false, ..
            }
            | EngineError::StepTimeout { .. }),
        ) => {
            // Permanent failure - mark node as failed. Not a breaker
            // failure: the dependency answered; the request was wrong.
            let (code, message) = match &error {
                EngineError::StepFailed {
                    message, details, ..
                } => (
                    super::step::workflow_error_name(details.as_ref()),
                    message.clone(),
                ),
                _ => ("States.Timeout", error.to_string()),
            };
            let marker = orch8_types::output::BlockOutput {
                id: uuid::Uuid::now_v7(),
                instance_id: instance.id,
                block_id: step_def.id.clone(),
                output: serde_json::json!({"__error__": true, "error": message, "error_code": code}),
                output_ref: Some("__error__".into()),
                output_size: 0,
                attempt: u16::try_from(attempt).unwrap_or(u16::MAX),
                created_at: chrono::Utc::now(),
            };
            super::step::persist_output(storage.as_ref(), &marker, Some(claim_token)).await?;
            evaluator::persist_node_state(
                storage.as_ref(),
                node,
                orch8_types::execution::NodeState::Failed,
                Some(claim_token),
            )
            .await?;
            Ok(false)
        }
        Err(e) => {
            evaluator::persist_node_state(
                storage.as_ref(),
                node,
                orch8_types::execution::NodeState::Failed,
                Some(claim_token),
            )
            .await?;
            Err(e)
        }
    }
}

/// Shared plugin-dispatch wiring for the `ActivePieces` / gRPC / WASM branches
/// of `execute_step_node`: build the `StepContext`, begin the effect guard,
/// and dispatch through `dispatch_plugin_with_effect`. `handler_fn` receives
/// the constructed context and performs the branch-specific handler call.
///
/// Ordering note: the `StepContext` is built *before* the effect guard (the
/// WASM branch's original ordering, borrowing `&ctx.params` /
/// `ctx.context.as_ref()`). This is behavior-identical to the guard-first
/// ordering the `ActivePieces` / gRPC branches previously used: `StepContext`
/// construction is pure (no I/O), and `begin_effect_guard` only borrows the
/// same params and context values. Callers that mutate params before the
/// guard must observe them (gRPC's `_grpc_endpoint` injection) do so before
/// calling this helper.
#[allow(clippy::too_many_arguments)]
async fn dispatch_plugin<F, Fut>(
    storage: &Arc<dyn StorageBackend>,
    instance: &TaskInstance,
    node: &ExecutionNode,
    step_def: &StepDef,
    params: serde_json::Value,
    step_context: ExecutionContext,
    attempt: u32,
    claim_token: chrono::DateTime<chrono::Utc>,
    handler_fn: F,
) -> Result<bool, EngineError>
where
    F: FnOnce(super::StepContext) -> Fut,
    Fut: std::future::Future<Output = Result<serde_json::Value, StepError>>,
{
    let ctx = super::StepContext {
        effect_admission: None,
        claim_token: Some(claim_token),
        instance_id: instance.id,
        tenant_id: instance.tenant_id.clone(),
        block_id: step_def.id.clone(),
        params,
        context: Arc::new(step_context),
        attempt,
        storage: Arc::clone(storage),
        wait_for_input: step_def.wait_for_input.clone(),
    };
    let effect_guard = begin_effect_guard(
        storage.as_ref(),
        instance,
        step_def,
        &ctx.params,
        attempt,
        ctx.context.as_ref(),
    )
    .await?;
    dispatch_plugin_with_effect(
        storage.as_ref(),
        node,
        attempt,
        move || handler_fn(ctx),
        step_def.output_schema.as_ref(),
        effect_guard,
        Some(claim_token),
    )
    .await
}

async fn begin_effect_guard<'a>(
    storage: &'a dyn StorageBackend,
    instance: &TaskInstance,
    step_def: &StepDef,
    params: &serde_json::Value,
    attempt: u32,
    context: &ExecutionContext,
) -> Result<Option<crate::effect_guard::EffectGuard<'a>>, EngineError> {
    crate::effect_guard::EffectGuard::begin_step(
        storage,
        instance,
        step_def,
        params,
        attempt,
        context.runtime.dry_run,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use orch8_storage::OptionalCapabilities as _;
    use orch8_storage::{InstanceStore, sqlite::SqliteStorage};
    use orch8_types::ids::{InstanceId, Namespace, SequenceId, TenantId};
    use orch8_types::instance::{InstanceState, Priority, TaskInstance};

    /// Seed parent `task_instances` row to satisfy the `externalized_state` FK.
    async fn seed_instance(storage: &SqliteStorage, id: InstanceId) {
        let now = Utc::now();
        let inst = TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id,
            sequence_id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t"),
            namespace: Namespace::new("ns"),
            state: InstanceState::Running,
            next_fire_at: None,
            priority: Priority::Normal,
            timezone: "UTC".into(),
            metadata: serde_json::json!({}),
            context: ExecutionContext::default(),
            concurrency_key: None,
            max_concurrency: None,
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: now,
            updated_at: now,
        };
        storage.create_instance(&inst).await.unwrap();
    }

    #[tokio::test]
    async fn resolve_markers_inflates_externalized_fields() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let instance_id = InstanceId::new();
        seed_instance(&storage, instance_id).await;
        let payload = serde_json::json!({"inflated": true, "n": 42});
        async {
            storage
                .resources()?
                .save_externalized_state(instance_id, "inst:ctx:data:big", &payload)
                .await
        }
        .await
        .unwrap();

        let ctx = ExecutionContext {
            data: serde_json::json!({
                "small": "left-alone",
                "big": {"_externalized": true, "_ref": "inst:ctx:data:big"}
            }),
            ..ExecutionContext::default()
        };

        let resolved = resolve_markers(&storage, instance_id, ctx).await.unwrap();
        assert_eq!(resolved.data["small"], "left-alone");
        assert_eq!(resolved.data["big"], payload);
    }

    #[tokio::test]
    async fn resolve_markers_leaves_broken_ref_in_place() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let marker = serde_json::json!({"_externalized": true, "_ref": "missing:key"});
        let ctx = ExecutionContext {
            data: serde_json::json!({"broken": marker.clone()}),
            ..ExecutionContext::default()
        };
        let resolved = resolve_markers(&storage, InstanceId::new(), ctx)
            .await
            .unwrap();
        assert_eq!(resolved.data["broken"], marker);
    }

    #[tokio::test]
    async fn resolve_markers_is_noop_for_non_object_data() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let ctx = ExecutionContext {
            data: serde_json::json!("scalar"),
            ..ExecutionContext::default()
        };
        let resolved = resolve_markers(&storage, InstanceId::new(), ctx)
            .await
            .unwrap();
        assert_eq!(resolved.data, serde_json::json!("scalar"));
    }

    // ------------------------------------------------------------------
    // R6: template::resolve wiring into execute_step_node
    // ------------------------------------------------------------------

    use orch8_types::execution::{BlockType, ExecutionNode, NodeState};
    use orch8_types::ids::{BlockId, ExecutionNodeId};
    use orch8_types::output::BlockOutput;
    use orch8_types::sequence::StepDef;
    use std::sync::{Arc, Mutex};

    async fn seed_instance_with_context(
        storage: &dyn StorageBackend,
        id: InstanceId,
        mut context: ExecutionContext,
    ) {
        let now = Utc::now();
        context.runtime.run_id = Some(uuid::Uuid::now_v7().to_string());
        let inst = TaskInstance {
            claimed_at: Some(now),
            sub_tenant: None,
            id,
            sequence_id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t"),
            namespace: Namespace::new("ns"),
            state: InstanceState::Running,
            next_fire_at: None,
            priority: Priority::Normal,
            timezone: "UTC".into(),
            metadata: serde_json::json!({}),
            context,
            concurrency_key: None,
            max_concurrency: None,
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: now,
            updated_at: now,
        };
        storage.create_instance(&inst).await.unwrap();
    }

    fn mk_step_def(id: &str, handler: &str, params: serde_json::Value) -> StepDef {
        StepDef {
            id: BlockId::new(id),
            handler: handler.into(),
            params,
            delay: None,
            retry: None,
            timeout: None,
            rate_limit_key: None,
            rate_budget: None,
            placement: None,
            send_window: None,
            context_access: None,
            cancellable: true,
            wait_for_input: None,
            queue_name: None,
            deadline: None,
            on_deadline_breach: None,
            fallback_handler: None,
            cache_key: None,
            output_schema: None,
            when: None,
            compensation: None,
        }
    }

    async fn mk_step_node(
        storage: &dyn StorageBackend,
        instance_id: InstanceId,
        block_id: &str,
    ) -> ExecutionNode {
        let node = ExecutionNode {
            id: ExecutionNodeId::new(),
            instance_id,
            block_id: BlockId::new(block_id),
            parent_id: None,
            block_type: BlockType::Step,
            branch_index: None,
            state: NodeState::Running,
            started_at: Some(Utc::now()),
            completed_at: None,
        };
        storage.create_execution_node(&node).await.unwrap();
        node
    }

    async fn save_prior_output(
        storage: &dyn StorageBackend,
        instance_id: InstanceId,
        block_id: &str,
        output: serde_json::Value,
    ) {
        let bo = BlockOutput {
            id: uuid::Uuid::now_v7(),
            instance_id,
            block_id: BlockId::new(block_id),
            output,
            output_ref: None,
            output_size: 0,
            attempt: 0,
            created_at: Utc::now(),
        };
        storage.save_block_output(&bo).await.unwrap();
    }

    /// Fetch a freshly-populated `TaskInstance` from storage.
    async fn load_instance(storage: &dyn StorageBackend, id: InstanceId) -> TaskInstance {
        storage.get_instance(id).await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn execute_step_node_resolves_context_and_output_templates() {
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();

        let instance_id = InstanceId::new();
        let ctx = ExecutionContext {
            data: serde_json::json!({"order_id": 42}),
            ..ExecutionContext::default()
        };
        seed_instance_with_context(sqlite, instance_id, ctx).await;
        save_prior_output(
            sqlite,
            instance_id,
            "prev_step",
            serde_json::json!({"status": "done"}),
        )
        .await;

        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "templated_step").await;
        let step_def = mk_step_def(
            "templated_step",
            "capture_params",
            serde_json::json!({
                "instance_id": "{{context.data.order_id}}",
                "prev_status": "{{outputs.prev_step.status}}"
            }),
        );

        let captured: Arc<Mutex<Option<serde_json::Value>>> = Arc::new(Mutex::new(None));
        let captured_clone = Arc::clone(&captured);

        let mut registry = super::HandlerRegistry::new();
        registry.register("capture_params", move |ctx| {
            let captured = Arc::clone(&captured_clone);
            async move {
                *captured.lock().unwrap() = Some(ctx.params.clone());
                Ok(serde_json::json!({}))
            }
        });

        let more = execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();
        assert!(more);

        let seen = captured
            .lock()
            .unwrap()
            .clone()
            .expect("handler not called");
        assert_eq!(seen["instance_id"], 42);
        assert_eq!(seen["prev_status"], "done");
    }

    #[tokio::test]
    async fn execute_step_node_template_failure_fails_node() {
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();

        let instance_id = InstanceId::new();
        seed_instance_with_context(sqlite, instance_id, ExecutionContext::default()).await;
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "bad_template").await;

        // `{{nope.x}}` has an unknown template root — resolve_path returns
        // TemplateError, which should bubble up and fail the node.
        let step_def = mk_step_def(
            "bad_template",
            "capture_params",
            serde_json::json!({"x": "{{nope.x}}"}),
        );

        let mut registry = super::HandlerRegistry::new();
        registry.register("capture_params", |_ctx| async { Ok(serde_json::json!({})) });

        let more = execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();
        assert!(!more, "node should have failed");

        // Node state must have been transitioned to Failed by evaluator::fail_node.
        let refreshed = storage
            .get_execution_tree(instance_id)
            .await
            .unwrap()
            .into_iter()
            .find(|n| n.id == node.id)
            .unwrap();
        assert_eq!(refreshed.state, NodeState::Failed);
    }

    #[tokio::test]
    async fn execute_step_node_unparseable_when_guard_fails_node() {
        // M7: a `when` guard that fails to parse is a malformed step
        // definition, not a falsy condition — the lenient evaluator used to
        // swallow parse errors to `null` and silently skip the step. The node
        // must fail (same contract as template failures), which the evaluator
        // turns into an instance failure.
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();

        let instance_id = InstanceId::new();
        seed_instance_with_context(sqlite, instance_id, ExecutionContext::default()).await;
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "guarded").await;

        let mut step_def = mk_step_def("guarded", "capture_params", serde_json::json!({}));
        step_def.when = Some("5 5".into());

        let handler_called = std::sync::Arc::new(std::sync::Mutex::new(false));
        let handler_called_clone = std::sync::Arc::clone(&handler_called);
        let mut registry = super::HandlerRegistry::new();
        registry.register("capture_params", move |_ctx| {
            let flag = std::sync::Arc::clone(&handler_called_clone);
            async move {
                *flag.lock().unwrap() = true;
                Ok(serde_json::json!({}))
            }
        });

        let more = execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();
        assert!(!more, "node should have failed");
        assert!(
            !*handler_called.lock().unwrap(),
            "handler must not run when the when guard is unparseable"
        );

        let refreshed = storage
            .get_execution_tree(instance_id)
            .await
            .unwrap()
            .into_iter()
            .find(|n| n.id == node.id)
            .unwrap();
        assert_eq!(refreshed.state, NodeState::Failed);
    }

    #[tokio::test]
    async fn execute_step_node_resolves_templates_for_emit_event_params() {
        // Regression test for finding #1: emit_event handler (and every other
        // in-process handler) must receive fully-templated params.
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();

        let instance_id = InstanceId::new();
        let ctx = ExecutionContext {
            data: serde_json::json!({"slug": "user.signed_up"}),
            ..ExecutionContext::default()
        };
        seed_instance_with_context(sqlite, instance_id, ctx).await;
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "fire").await;
        let step_def = mk_step_def(
            "fire",
            "pretend_emit_event",
            serde_json::json!({"trigger_slug": "{{context.data.slug}}"}),
        );

        let captured: Arc<Mutex<Option<serde_json::Value>>> = Arc::new(Mutex::new(None));
        let captured_clone = Arc::clone(&captured);

        let mut registry = super::HandlerRegistry::new();
        registry.register("pretend_emit_event", move |ctx| {
            let captured = Arc::clone(&captured_clone);
            async move {
                *captured.lock().unwrap() = Some(ctx.params.clone());
                Ok(serde_json::json!({"emitted": 1}))
            }
        });

        execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();

        let seen = captured
            .lock()
            .unwrap()
            .clone()
            .expect("handler not called");
        assert_eq!(seen["trigger_slug"], "user.signed_up");
    }

    // ------------------------------------------------------------------
    // step_block edge cases (SB1-SB8)
    // ------------------------------------------------------------------

    // SB1: unregistered handler dispatches to external worker queue; node → Waiting.
    #[tokio::test]
    async fn execute_step_node_unregistered_handler_dispatches_external() {
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();
        let instance_id = InstanceId::new();
        seed_instance_with_context(sqlite, instance_id, ExecutionContext::default()).await;
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "ext_step").await;
        let step_def = mk_step_def(
            "ext_step",
            "unregistered_remote_handler",
            serde_json::json!({}),
        );

        let registry = super::HandlerRegistry::new();
        execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();

        let refreshed = storage
            .get_execution_tree(instance_id)
            .await
            .unwrap()
            .into_iter()
            .find(|n| n.id == node.id)
            .unwrap();
        assert_eq!(
            refreshed.state,
            NodeState::Waiting,
            "external-dispatched step waits"
        );
    }

    // SB2: registered handler returns Ok → node Completed, block output saved.
    #[tokio::test]
    async fn execute_step_node_registered_handler_completes_and_saves_output() {
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();
        let instance_id = InstanceId::new();
        seed_instance_with_context(sqlite, instance_id, ExecutionContext::default()).await;
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "done_step").await;
        let step_def = mk_step_def("done_step", "h", serde_json::json!({}));

        let mut registry = super::HandlerRegistry::new();
        registry.register("h", |_ctx| async { Ok(serde_json::json!({"ok": true})) });

        execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();

        let refreshed = storage
            .get_execution_tree(instance_id)
            .await
            .unwrap()
            .into_iter()
            .find(|n| n.id == node.id)
            .unwrap();
        assert_eq!(refreshed.state, NodeState::Completed);
        let outs = storage.get_all_outputs(instance_id).await.unwrap();
        assert!(!outs.is_empty(), "block output persisted");
        assert!(outs.iter().any(|o| o.block_id == step_def.id));
    }

    // SB3: self-modify output injects blocks into the instance.
    #[tokio::test]
    async fn execute_step_node_self_modify_injects_blocks() {
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();
        let instance_id = InstanceId::new();
        seed_instance_with_context(sqlite, instance_id, ExecutionContext::default()).await;
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "sm_step").await;
        let step_def = mk_step_def("sm_step", "sm", serde_json::json!({}));

        let injected =
            serde_json::json!([{"type": "step", "id": "new", "handler": "h", "params": {}}]);
        let inj_clone = injected.clone();
        let mut registry = super::HandlerRegistry::new();
        registry.register("sm", move |_ctx| {
            let inj = inj_clone.clone();
            async move { Ok(serde_json::json!({"_self_modify": true, "blocks": inj})) }
        });

        execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();

        let stored = storage.get_injected_blocks(instance_id).await.unwrap();
        assert_eq!(stored, Some(injected), "self-modify blocks persisted");
    }

    // SB4: self-modify without blocks key is a no-op (no injection).
    #[tokio::test]
    async fn execute_step_node_self_modify_without_blocks_is_noop() {
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();
        let instance_id = InstanceId::new();
        seed_instance_with_context(sqlite, instance_id, ExecutionContext::default()).await;
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "sm2").await;
        let step_def = mk_step_def("sm2", "sm2h", serde_json::json!({}));

        let mut registry = super::HandlerRegistry::new();
        registry.register("sm2h", |_ctx| async {
            Ok(serde_json::json!({"_self_modify": true}))
        });

        execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();
        let stored = storage.get_injected_blocks(instance_id).await.unwrap();
        assert!(stored.is_none() || stored == Some(serde_json::Value::Null));
    }

    // SB5: context_access filter hides non-allowed fields from handler.
    #[tokio::test]
    async fn execute_step_node_context_access_filters_fields() {
        use orch8_types::sequence::{ContextAccess, FieldAccess};
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();
        let instance_id = InstanceId::new();
        let ctx = ExecutionContext {
            data: serde_json::json!({"allowed": "yes", "secret": "nope"}),
            ..ExecutionContext::default()
        };
        seed_instance_with_context(sqlite, instance_id, ctx).await;
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "filtered").await;
        let mut step_def = mk_step_def("filtered", "cap", serde_json::json!({}));
        step_def.context_access = Some(ContextAccess {
            data: FieldAccess::Fields {
                fields: vec!["allowed".into()],
            },
            config: true,
            audit: false,
            runtime: false,
        });

        let captured_ctx: Arc<Mutex<Option<ExecutionContext>>> = Arc::new(Mutex::new(None));
        let captured_clone = Arc::clone(&captured_ctx);
        let mut registry = super::HandlerRegistry::new();
        registry.register("cap", move |ctx| {
            let cap = Arc::clone(&captured_clone);
            async move {
                *cap.lock().unwrap() = Some((*ctx.context).clone());
                Ok(serde_json::json!({}))
            }
        });

        execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();
        let seen = captured_ctx
            .lock()
            .unwrap()
            .clone()
            .expect("handler not called");
        assert_eq!(seen.data.get("allowed"), Some(&serde_json::json!("yes")));
        assert!(
            seen.data.get("secret").is_none() || seen.data["secret"].is_null(),
            "secret should be filtered out, got: {:?}",
            seen.data
        );
    }

    // SB6: unregistered handler external dispatch preserves queue_name on worker_task.
    #[tokio::test]
    async fn execute_step_node_external_dispatch_preserves_queue_name() {
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();
        let instance_id = InstanceId::new();
        seed_instance_with_context(sqlite, instance_id, ExecutionContext::default()).await;
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "q_step").await;
        let mut step_def = mk_step_def("q_step", "external_q", serde_json::json!({}));
        step_def.queue_name = Some("high-priority".into());

        let registry = super::HandlerRegistry::new();
        execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();

        let filter = orch8_types::worker_filter::WorkerTaskFilter {
            tenant_id: None,
            states: None,
            handler_name: Some("external_q".into()),
            worker_id: None,
            queue_name: None,
            default_queue: false,
            instance_id: None,
        };
        let tasks = storage
            .list_worker_tasks(&filter, &orch8_types::filter::Pagination::default())
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].queue_name.as_deref(), Some("high-priority"));
    }

    // SB7: unknown template root path fails the node with no handler invocation.
    #[tokio::test]
    async fn execute_step_node_template_error_does_not_invoke_handler() {
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();
        let instance_id = InstanceId::new();
        seed_instance_with_context(sqlite, instance_id, ExecutionContext::default()).await;
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "tpl_err").await;
        let step_def = mk_step_def(
            "tpl_err",
            "should_not_run",
            serde_json::json!({"v": "{{unknown.path}}"}),
        );

        let call_count: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let call_count_clone = Arc::clone(&call_count);
        let mut registry = super::HandlerRegistry::new();
        registry.register("should_not_run", move |_ctx| {
            let c = Arc::clone(&call_count_clone);
            async move {
                *c.lock().unwrap() += 1;
                Ok(serde_json::json!({}))
            }
        });

        execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();
        assert_eq!(
            *call_count.lock().unwrap(),
            0,
            "handler must not run on template error"
        );
        let refreshed = storage
            .get_execution_tree(instance_id)
            .await
            .unwrap()
            .into_iter()
            .find(|n| n.id == node.id)
            .unwrap();
        assert_eq!(refreshed.state, NodeState::Failed);
    }

    // SB8: self-modify with position inserts into existing injected list at position.
    #[tokio::test]
    async fn execute_step_node_self_modify_with_position_inserts() {
        let storage: Arc<dyn orch8_storage::StorageBackend> =
            Arc::new(SqliteStorage::in_memory().await.unwrap());
        let sqlite: &dyn StorageBackend = storage.as_ref();
        let instance_id = InstanceId::new();
        seed_instance_with_context(sqlite, instance_id, ExecutionContext::default()).await;
        // Pre-seed an existing injected list.
        storage
            .inject_blocks(
                instance_id,
                &serde_json::json!([{"existing": "a"}, {"existing": "c"}]),
            )
            .await
            .unwrap();
        let instance = load_instance(sqlite, instance_id).await;
        let node = mk_step_node(sqlite, instance_id, "sm_pos").await;
        let step_def = mk_step_def("sm_pos", "smp", serde_json::json!({}));

        let mut registry = super::HandlerRegistry::new();
        registry.register("smp", |_ctx| async {
            Ok(serde_json::json!({
                "_self_modify": true,
                "blocks": [{"existing": "b"}],
                "position": 1,
            }))
        });

        execute_step_node(
            &storage,
            &registry,
            &instance,
            &node,
            &step_def,
            &OutputsSnapshot::new(),
        )
        .await
        .unwrap();
        let stored = storage
            .get_injected_blocks(instance_id)
            .await
            .unwrap()
            .unwrap();
        let arr = stored.as_array().unwrap();
        assert_eq!(arr.len(), 3, "block inserted at position 1");
        assert_eq!(arr[0]["existing"], "a");
        assert_eq!(arr[1]["existing"], "b");
        assert_eq!(arr[2]["existing"], "c");
    }
}

#[cfg(test)]
mod preparation_claim_tests;
