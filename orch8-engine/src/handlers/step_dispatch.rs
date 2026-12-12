use std::future::Future;

use orch8_storage::StorageBackend;
use orch8_types::context::ExecutionContext;
use orch8_types::execution::{ExecutionNode, NodeState};
use orch8_types::ids::InstanceId;
use orch8_types::instance::TaskInstance;
use orch8_types::plugin::PluginType;
use orch8_types::sequence::StepDef;

use crate::error::EngineError;
use crate::evaluator;

/// Dispatch a plugin handler and map the `StepError` result to node state transitions.
///
/// On success the output is persisted as a `BlockOutput` for the node's
/// `(instance_id, block_id)` so downstream steps can reference
/// `{{outputs.<block_id>.*}}` — matching how the in-process registry path
/// saves step outputs. Previously the output was discarded, leaving plugin
/// steps invisible to templating and causing `getOutputs` to miss them.
#[allow(clippy::too_many_lines)]
#[cfg(test)]
async fn dispatch_plugin<F, Fut>(
    storage: &dyn StorageBackend,
    node: &ExecutionNode,
    attempt: u32,
    handler_fn: F,
    output_schema: Option<&serde_json::Value>,
) -> Result<bool, EngineError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<serde_json::Value, orch8_types::error::StepError>>,
{
    dispatch_plugin_with_effect(
        storage,
        node,
        attempt,
        handler_fn,
        output_schema,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_lines)] // one linear branch keeps effect and node transitions auditable
pub(crate) async fn dispatch_plugin_with_effect<F, Fut>(
    storage: &dyn StorageBackend,
    node: &ExecutionNode,
    attempt: u32,
    handler_fn: F,
    output_schema: Option<&serde_json::Value>,
    mut effect_guard: Option<crate::effect_guard::EffectGuard<'_>>,
    claim_token: Option<chrono::DateTime<chrono::Utc>>,
) -> Result<bool, EngineError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<serde_json::Value, orch8_types::error::StepError>>,
{
    #[allow(clippy::single_match_else)]
    match handler_fn().await {
        Ok(output) => {
            if let Some(guard) = effect_guard.take() {
                guard.commit(&output).await?;
            }
            if let Some(schema) = output_schema
                && let Ok(validator) = jsonschema::validator_for(schema)
            {
                let errors: Vec<String> = validator
                    .iter_errors(&output)
                    .map(|e| {
                        let path = e.instance_path().to_string();
                        if path.is_empty() {
                            e.to_string()
                        } else {
                            format!("at {path}: {e}")
                        }
                    })
                    .collect();
                if !errors.is_empty() {
                    tracing::error!(
                        instance_id = %node.instance_id,
                        block_id = %node.block_id,
                        errors = %errors.join("; "),
                        "plugin output failed output_schema validation — failing node"
                    );
                    evaluator::persist_node_state(storage, node, NodeState::Failed, claim_token)
                        .await?;
                    return Ok(false);
                }
            }

            let output_size = serde_json::to_vec(&output)
                .map_or(0, |v| u32::try_from(v.len()).unwrap_or(u32::MAX));
            let bo = orch8_types::output::BlockOutput {
                id: uuid::Uuid::now_v7(),
                instance_id: node.instance_id,
                block_id: node.block_id.clone(),
                output,
                output_ref: None,
                output_size,
                attempt: u16::try_from(attempt).unwrap_or(u16::MAX),
                created_at: chrono::Utc::now(),
            };
            // Output persistence is part of the success contract. Previously
            // this was logged and swallowed, completing the node while its
            // output was missing — downstream `{{outputs.<block_id>...}}`
            // references then evaluated against a blank value while the
            // workflow advanced as if the step succeeded. Fail the node
            // instead so templating sees a consistent world.
            if let Err(e) = super::step::persist_output(storage, &bo, claim_token).await {
                if matches!(e, EngineError::ClaimLost { .. }) || e.is_transient_storage() {
                    return Err(e);
                }
                tracing::error!(
                    instance_id = %node.instance_id,
                    block_id = %node.block_id,
                    error = %e,
                    "plugin handler: save_block_output failed — failing node to avoid stale-output downstream"
                );
                evaluator::persist_node_state(storage, node, NodeState::Failed, claim_token)
                    .await?;
                return Ok(false);
            }
            evaluator::persist_node_state(storage, node, NodeState::Completed, claim_token).await?;
            Ok(true)
        }
        Err(step_err) => {
            let (msg, is_retryable, details) = match &step_err {
                orch8_types::error::StepError::ClaimLost => {
                    return Err(EngineError::ClaimLost {
                        instance_id: node.instance_id,
                    });
                }
                orch8_types::error::StepError::Permanent { message, details } => {
                    (message.clone(), false, details.clone())
                }
                orch8_types::error::StepError::Retryable { message, details } => {
                    (message.clone(), true, details.clone())
                }
            };
            if let Some(guard) = effect_guard.take() {
                guard.mark_unknown().await?;
            }
            // Previously the StepError was matched as `Err(_)` — the error
            // message, details, and retryable flag were all discarded before
            // `fail_node`. That left operators staring at a silently-failed
            // node with zero signal about why: an empty `log` stream, no
            // `error_message` on the `BlockOutput`, no trace of the HTTP/gRPC
            // transport error, timeout, or upstream 4xx/5xx.
            //
            // At minimum, surface the structured error at tracing::error so
            // log-based alerting can pick it up. Persist an error-tagged
            // `BlockOutput` so downstream templating / the UI can distinguish
            // "step never ran" from "step ran and blew up".
            tracing::error!(
                instance_id = %node.instance_id,
                block_id = %node.block_id,
                retryable = is_retryable,
                error = %msg,
                details = ?details,
                "plugin handler returned an error"
            );
            let err_output = serde_json::json!({
                "__error__": true,
                "retryable": is_retryable,
                "message": msg,
                "details": details,
            });
            let output_size = serde_json::to_vec(&err_output)
                .map_or(0, |v| u32::try_from(v.len()).unwrap_or(u32::MAX));
            let bo = orch8_types::output::BlockOutput {
                id: uuid::Uuid::now_v7(),
                instance_id: node.instance_id,
                block_id: node.block_id.clone(),
                output: err_output,
                output_ref: Some("__error__".into()),
                output_size,
                attempt: u16::try_from(attempt).unwrap_or(u16::MAX),
                created_at: chrono::Utc::now(),
            };
            if let Err(persist_err) = super::step::persist_output(storage, &bo, claim_token).await {
                if matches!(persist_err, EngineError::ClaimLost { .. })
                    || persist_err.is_transient_storage()
                {
                    return Err(persist_err);
                }
                // Non-fatal: still fail the node. A missing error-marker is
                // strictly worse UX than a missing success-output, but not
                // load-bearing for correctness.
                tracing::warn!(
                    instance_id = %node.instance_id,
                    block_id = %node.block_id,
                    error = %persist_err,
                    "plugin handler: failed to persist error marker; proceeding with fail_node"
                );
            }
            // NOTE: plugin dispatch currently fails the node permanently on
            // any StepError. A future change should honour `retryable` and
            // re-schedule via the same backoff path as the in-process
            // handler — that requires threading `instance` + `step_def.retry`
            // into this helper. Tracked as follow-up to Issue 3's fix.
            evaluator::persist_node_state(storage, node, NodeState::Failed, claim_token).await?;
            Ok(false)
        }
    }
}

/// Why a step could not be handed to a remote runtime. Always permanent: the
/// step definition (or its placement against policy) is wrong, so retrying
/// would fail identically.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RemoteDispatchRejected(pub String);

/// Prepared dispatch values carried together into durable queue admission.
pub(crate) struct PreparedWorkerDispatch {
    pub resolved_params: serde_json::Value,
    pub step_context: ExecutionContext,
    pub attempt: u32,
    pub carries_credentials: bool,
}

/// Build, persist, and announce the durable worker task for one step attempt.
///
/// Shared by the tree evaluator and the fast path so placement, effect, and
/// ownership bookkeeping cannot drift between them. `resolved_params` must
/// already have been through template + credential resolution, except for a
/// hard-placed step, whose `credentials://` references are kept for the
/// claiming executor to resolve locally (hybrid mode; the task then requires
/// those credential ids as runtime facts). `carries_credentials` says whether
/// the unresolved params referenced `credentials://` material.
pub(crate) async fn enqueue_worker_task(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    step_def: &StepDef,
    prepared: PreparedWorkerDispatch,
    fence: &orch8_storage::worker_invocation::WorkerDispatchFence,
) -> Result<Result<orch8_types::worker::WorkerTask, RemoteDispatchRejected>, EngineError> {
    use orch8_types::worker::{WorkerTask, WorkerTaskState};

    let PreparedWorkerDispatch {
        resolved_params,
        step_context,
        attempt,
        carries_credentials,
    } = prepared;
    let (requirements, resolved_params) =
        match orch8_types::worker::take_runtime_requirements(resolved_params) {
            Ok(split) => split,
            Err(message) => return Ok(Err(RemoteDispatchRejected(message))),
        };
    let AslWorkerInput {
        params,
        timeout_ms,
        heartbeat_timeout_secs,
        callback_paths,
    } = match asl_worker_input(step_def, resolved_params) {
        Ok(values) => values,
        Err(rejection) => return Ok(Err(rejection)),
    };
    let wait_for_callback = callback_paths.is_some();
    if let Some(message) =
        placement_rejection(storage, instance, &requirements, carries_credentials).await?
    {
        return Ok(Err(RemoteDispatchRejected(message)));
    }
    let attempt_u16 = u16::try_from(attempt).map_err(|_| {
        tracing::warn!(
            instance_id = %instance.id,
            attempt = %attempt,
            "attempt counter exceeds u16::MAX, rejecting dispatch"
        );
        orch8_types::error::StorageError::Query("attempt counter overflow".into())
    })?;

    // Apply dynamic queue routing: a (tenant, handler) rule may override the
    // step's declared queue at enqueue time.
    let queue_name = crate::queue_routing::resolve_queue(
        storage,
        &instance.tenant_id,
        &step_def.handler,
        step_def.queue_name.clone(),
    )
    .await;

    let continuity_epoch = fence.continuity.as_ref().map(|scope| scope.epoch);

    // W3C trace context for the worker: the dispatching span's context when
    // OpenTelemetry is active, else a deterministic per-instance context.
    let task_id = uuid::Uuid::now_v7();
    let mut worker_context = step_context;
    worker_context.runtime.traceparent = Some(crate::trace_context::dispatch_traceparent(
        instance.id.into_uuid(),
        task_id,
    ));

    let mut context = serde_json::to_value(&worker_context)
        .map_err(orch8_types::error::StorageError::Serialization)?;
    if let Some(paths) = callback_paths {
        context[orch8_types::worker::ASL_CALLBACK_PATHS] = serde_json::json!(paths);
    }
    let task = WorkerTask {
        id: task_id,
        instance_id: instance.id,
        block_id: step_def.id.clone(),
        handler_name: step_def.handler.clone(),
        queue_name,
        requirements,
        params,
        // Context already had `context_access` filtering and externalization
        // markers inflated upstream — the remote process can't be trusted to
        // filter on its own.
        context,
        attempt: attempt_u16,
        timeout_ms,
        heartbeat_timeout_secs,
        wait_for_callback,
        state: WorkerTaskState::Pending,
        worker_id: None,
        claimed_at: None,
        heartbeat_at: None,
        claim_epoch: 0,
        resume_checkpoint: None,
        checkpoint_seq: 0,
        completed_at: None,
        output: None,
        error_message: None,
        error_retryable: None,
        created_at: chrono::Utc::now(),
        effect_id: None,
        continuity_epoch,
        lease_secs: None,
        carries_credentials,
        claimed_runtime_kind: None,
    };

    let actual_id = crate::effect_guard::publish_worker_dispatch(storage, task, fence).await?;
    let task = storage
        .get_worker_task(actual_id)
        .await?
        .ok_or(EngineError::ClaimLost {
            instance_id: instance.id,
        })?;
    announce_worker_task(storage, instance, &task).await;

    Ok(Ok(task))
}

/// Only importer-owned task metadata can force worker dispatch.
pub(crate) fn requires_asl_worker(step: &StepDef) -> bool {
    step.params
        .get(orch8_types::worker::ASL_TIMEOUT_PARAM)
        .is_some()
        || has_asl_heartbeat(step)
        || asl_callback_params(step).is_some()
}

fn asl_timeout_payload(step: &StepDef) -> &serde_json::Value {
    step.params
        .get(orch8_types::worker::ASL_TIMEOUT_PARAM)
        .and_then(|timeout| timeout.get("params"))
        .unwrap_or(&step.params)
}

fn asl_callback_params(step: &StepDef) -> Option<&serde_json::Value> {
    use orch8_types::worker::{ASL_CALLBACK_PARAM, ASL_HEARTBEAT_PARAM};
    let params = asl_timeout_payload(step);
    params
        .get(ASL_HEARTBEAT_PARAM)
        .and_then(|heartbeat| heartbeat.get("params"))
        .unwrap_or(params)
        .get(ASL_CALLBACK_PARAM)
        .and_then(|callback| callback.get("params"))
}

fn take_asl_callback(
    step: &StepDef,
    params: &mut serde_json::Value,
) -> Result<Option<Vec<orch8_types::worker::CallbackParameter>>, RemoteDispatchRejected> {
    use orch8_types::worker::{ASL_CALLBACK_PARAM, CallbackParameter};
    let Some(template) = asl_callback_params(step) else {
        return Ok(None);
    };
    let mut payload = params
        .get_mut(ASL_CALLBACK_PARAM)
        .and_then(|callback| callback.get_mut("params"))
        .map(serde_json::Value::take)
        .ok_or_else(|| RemoteDispatchRejected("invalid callback parameter template".into()))?;
    // Collect insertion paths from the static template only. Runtime input
    // cannot mark additional destinations for the callback credential.
    let mut paths = Vec::new();
    collect_callback_paths(template, "", &mut paths);
    let mut parameters = Vec::with_capacity(paths.len());
    for (path, intrinsic) in paths {
        let slot = payload
            .pointer_mut(&path)
            .ok_or_else(|| RemoteDispatchRejected("callback parameter path changed".into()))?;
        let resolved = slot.take();
        parameters.push(if intrinsic {
            CallbackParameter::Intrinsic {
                pointer: path,
                expression: serde_json::from_value(resolved).map_err(|_| {
                    RemoteDispatchRejected("invalid resolved callback intrinsic".into())
                })?,
            }
        } else {
            CallbackParameter::Token(path)
        });
    }
    *params = payload;
    Ok(Some(parameters))
}

fn collect_callback_paths(value: &serde_json::Value, path: &str, paths: &mut Vec<(String, bool)>) {
    use serde_json::Value;
    match value {
        Value::Object(object)
            if object.len() == 1
                && object.get(orch8_types::worker::ASL_CALLBACK_TOKEN)
                    == Some(&Value::Bool(true)) =>
        {
            paths.push((path.to_owned(), false));
        }
        Value::String(template)
            if orch8_types::asl_intrinsic::Intrinsic::from_callback_template(template)
                .is_some() =>
        {
            paths.push((path.to_owned(), true));
        }
        Value::Object(object) => {
            for (key, value) in object {
                let key = key.replace('~', "~0").replace('/', "~1");
                collect_callback_paths(value, &format!("{path}/{key}"), paths);
            }
        }
        Value::Array(array) => {
            for (index, value) in array.iter().enumerate() {
                collect_callback_paths(value, &format!("{path}/{index}"), paths);
            }
        }
        _ => {}
    }
}

fn has_asl_heartbeat(step: &StepDef) -> bool {
    asl_timeout_payload(step)
        .get(orch8_types::worker::ASL_HEARTBEAT_PARAM)
        .is_some()
}

struct AslWorkerInput {
    params: serde_json::Value,
    timeout_ms: Option<i64>,
    heartbeat_timeout_secs: Option<u32>,
    callback_paths: Option<Vec<orch8_types::worker::CallbackParameter>>,
}

fn asl_worker_input(
    step: &StepDef,
    mut params: serde_json::Value,
) -> Result<AslWorkerInput, RemoteDispatchRejected> {
    let key = orch8_types::worker::ASL_TIMEOUT_PARAM;
    let mut timeout_ms = step
        .timeout
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    if step.params.get(key).is_some() {
        let mut config = params
            .get_mut(key)
            .map_or(serde_json::Value::Null, serde_json::Value::take);
        let seconds = config["seconds"]
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .filter(|seconds| *seconds != 0)
            .ok_or_else(|| {
                RemoteDispatchRejected(
                    "task timeout must resolve to a positive integer in seconds".into(),
                )
            })?;
        timeout_ms = Some(i64::from(seconds) * 1000);
        params = config["params"].take();
    }
    let (heartbeat_timeout_secs, mut params) = take_asl_heartbeat(step, params)?;
    let callback_paths = take_asl_callback(step, &mut params)?;
    let timeout_ms = timeout_ms.or(callback_paths
        .as_ref()
        .map(|_| orch8_types::worker::ASL_CALLBACK_DEFAULT_TIMEOUT_MS));
    if let (Some(heartbeat), Some(timeout_ms)) = (heartbeat_timeout_secs, timeout_ms)
        && i64::from(heartbeat) * 1000 >= timeout_ms
    {
        return Err(RemoteDispatchRejected(
            "heartbeat deadline must be less than the task timeout".into(),
        ));
    }
    Ok(AslWorkerInput {
        params,
        timeout_ms,
        heartbeat_timeout_secs,
        callback_paths,
    })
}

/// Remove importer metadata after templates are evaluated, preserving the worker input shape.
fn take_asl_heartbeat(
    step: &StepDef,
    mut params: serde_json::Value,
) -> Result<(Option<u32>, serde_json::Value), RemoteDispatchRejected> {
    let key = orch8_types::worker::ASL_HEARTBEAT_PARAM;
    if !has_asl_heartbeat(step) {
        return Ok((None, params));
    }
    let mut config = params
        .get_mut(key)
        .map_or(serde_json::Value::Null, serde_json::Value::take);
    let seconds = config["seconds"]
        .as_u64()
        .and_then(|value| u32::try_from(value).ok())
        .filter(|seconds| *seconds > 0)
        .ok_or_else(|| {
            RemoteDispatchRejected(
                "heartbeat deadline must resolve to a positive integer in seconds".into(),
            )
        })?;
    Ok((Some(seconds), config["params"].take()))
}

/// Announce only the task retained by the successful queue transaction.
async fn announce_worker_task(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    task: &orch8_types::worker::WorkerTask,
) {
    Box::pin(crate::step_placement::record_placement_status(
        storage, instance, task,
    ))
    .await;

    // Push-mode queues: POST an id-only wake-up hint (best-effort; the
    // durable row above is the source of truth).
    crate::push::maybe_push_task(
        storage,
        instance.tenant_id.as_str(),
        task,
        &tokio_util::sync::CancellationToken::new(),
    )
    .await;
}

/// Capture remote authority before conditions, templates or credentials await.
/// A missing fence is usable only for a step that ultimately stays in-process.
pub(crate) async fn prepare_dispatch_fence(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    step: &StepDef,
    claim_token: chrono::DateTime<chrono::Utc>,
    selection: &orch8_storage::worker_invocation::WorkerDispatchSelection,
) -> Result<Option<orch8_storage::worker_invocation::WorkerDispatchFence>, EngineError> {
    let mut source = instance.clone();
    source.claimed_at = Some(claim_token);
    Ok(storage
        .prepare_worker_dispatch(&source, &step.id, selection)
        .await?)
}

/// Validate a step's placement before anything is persisted: `$runtime`
/// facts and policy are well-formed, a credential-bearing step is not placed
/// on browsers, and (for placed steps) locality allows it — recording the
/// placement decision. `Some(message)` = permanent rejection.
async fn placement_rejection(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    requirements: &orch8_types::continuity::CapsuleRequirements,
    carries_credentials: bool,
) -> Result<Option<String>, EngineError> {
    if let Err(error) = crate::placement::validate_requirements(requirements) {
        return Ok(Some(format!("invalid $runtime placement: {error}")));
    }
    if let Some(policy) = &requirements.policy
        && let Err(error) = crate::placement::validate_policy(policy)
    {
        return Ok(Some(format!("invalid $runtime locality policy: {error}")));
    }
    // A browser never receives secrets. A step placed only on browser
    // runtimes (or targeted at a registered browser runtime) that references
    // credentials can never run safely: fail it permanently now instead of
    // leaving a task no eligible node may claim.
    if carries_credentials && placed_on_browser(storage, instance, requirements).await? {
        return Ok(Some(BROWSER_CREDENTIALS_REJECTION.to_owned()));
    }
    // Placed steps: evaluate residency/locality now and record the decision
    // as placement evidence; a definitive denial fails the step permanently.
    if requirements.is_remote_placement() || requirements.has_locality_policy() {
        let execution =
            crate::effect_guard::ensure_effect_scope(storage, &instance.tenant_id, instance.id)
                .await?;
        let now = chrono::Utc::now();
        let candidates = crate::placement::candidate_runtimes(
            storage,
            &instance.tenant_id,
            requirements,
            &[],
            now,
        )
        .await?;
        let placement = crate::placement::evaluate_dispatch_placement(
            instance.tenant_id.clone(),
            execution.continuity_id,
            execution.epoch,
            requirements,
            &candidates,
            now,
        );
        async {
            storage
                .continuity()?
                .save_placement_decision(&placement.decision)
                .await
        }
        .await?;
        if !placement.denial_codes.is_empty() {
            return Ok(Some(format!(
                "placement denied by locality policy ({}); decision {}",
                placement.denial_codes.join(", "),
                placement.decision.id
            )));
        }
    }
    Ok(None)
}

/// Make a permanent remote-dispatch rejection (invalid placement, locality
/// denial, credentials placed on a browser) observable before the step is
/// failed: an error log, an `__error__` block output carrying the reason
/// (visible through `GET /instances/{id}/outputs`), and a
/// `remote_dispatch_rejected` audit event. Shared by the tree evaluator and
/// the flat fast path so neither can drop the reason. Best-effort: a
/// persistence failure is logged and never masks the rejection itself.
pub(crate) async fn record_remote_dispatch_rejection(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    step_def: &StepDef,
    attempt: u32,
    message: &str,
) {
    tracing::error!(
        instance_id = %instance.id,
        block_id = %step_def.id,
        handler = %step_def.handler,
        error = %message,
        "remote dispatch rejected — failing the step permanently"
    );
    let err_output = serde_json::json!({
        "__error__": true,
        "retryable": false,
        "message": message,
    });
    let output_size =
        serde_json::to_vec(&err_output).map_or(0, |v| u32::try_from(v.len()).unwrap_or(u32::MAX));
    if let Err(error) = storage
        .save_block_output(&orch8_types::output::BlockOutput {
            id: uuid::Uuid::now_v7(),
            instance_id: instance.id,
            block_id: step_def.id.clone(),
            output: err_output,
            output_ref: Some("__error__".into()),
            output_size,
            attempt: u16::try_from(attempt).unwrap_or(u16::MAX),
            created_at: chrono::Utc::now(),
        })
        .await
    {
        tracing::warn!(%error, "failed to persist remote-dispatch rejection marker");
    }
    crate::lifecycle::audit_event(
        storage,
        instance.id,
        &instance.tenant_id,
        "remote_dispatch_rejected",
        Some(step_def.id.as_str()),
        serde_json::json!({
            "handler": step_def.handler,
            "attempt": attempt,
            "error": message,
        }),
    )
    .await;
}

/// Permanent failure for a credential-bearing step placed on browsers.
pub(crate) const BROWSER_CREDENTIALS_REJECTION: &str =
    "steps placed on browser runtimes cannot receive credentials";

/// Whether only browser runtimes can execute a step with these requirements:
/// its kinds are browser-only, or it targets a runtime registered as a
/// browser. (Unregistered targets are still protected at claim time: a
/// browser claimant never receives a credential-bearing task.)
async fn placed_on_browser(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    requirements: &orch8_types::continuity::CapsuleRequirements,
) -> Result<bool, EngineError> {
    if requirements.is_browser_only() {
        return Ok(true);
    }
    let Some(target) = requirements.runtime_id else {
        return Ok(false);
    };
    Ok(async {
        storage
            .continuity()?
            .get_runtime_capability(&instance.tenant_id, target, chrono::Utc::now())
            .await
    }
    .await?
    .is_some_and(|runtime| runtime.kind == orch8_types::continuity::RuntimeKind::Browser))
}

/// Dispatch a step within the execution tree to the external worker queue.
/// The node is marked Waiting; the instance state is NOT changed here.
///
/// `resolved_params` must already have been through template + credential
/// resolution — external workers receive materialised values, not raw
/// `{{…}}` or `credentials://…` strings (browsers never receive such steps).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn dispatch_step_to_external_worker(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    node: &ExecutionNode,
    step_def: &StepDef,
    resolved_params: serde_json::Value,
    step_context: ExecutionContext,
    attempt: u32,
    carries_credentials: bool,
    fence: &orch8_storage::worker_invocation::WorkerDispatchFence,
) -> Result<bool, EngineError> {
    match enqueue_worker_task(
        storage,
        instance,
        step_def,
        PreparedWorkerDispatch {
            resolved_params,
            step_context,
            attempt,
            carries_credentials,
        },
        fence,
    )
    .await?
    {
        Ok(_) => {}
        Err(RemoteDispatchRejected(message)) => {
            record_remote_dispatch_rejection(storage, instance, step_def, attempt, &message).await;
            evaluator::fail_node(storage, node.id).await?;
            return Ok(false);
        }
    }

    tracing::info!(
        instance_id = %instance.id,
        block_id = %step_def.id,
        handler = %step_def.handler,
        "dispatched tree step to external worker queue"
    );

    Ok(false) // No more work in this tick — instance is now Waiting.
}

/// Called when an external worker completes a task that belongs to an execution tree.
/// Marks the corresponding execution node as completed.
pub async fn complete_external_step_node(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    block_id: &orch8_types::ids::BlockId,
) -> Result<(), EngineError> {
    let tree = storage.get_execution_tree(instance_id).await?;
    if let Some(node) = tree.iter().find(|n| {
        n.block_id == *block_id && matches!(n.state, NodeState::Running | NodeState::Waiting)
    }) {
        evaluator::complete_node(storage, node.id).await?;
    }
    Ok(())
}

/// Look up a plugin name in the registry and return its source path/endpoint.
/// Returns `None` if the plugin isn't registered (caller falls back to the raw handler name).
///
/// Scoped to the instance's tenant: only that tenant's plugins and shared
/// (empty-tenant) plugins resolve, so one tenant cannot run another tenant's
/// registered module/endpoint by naming it.
pub(crate) async fn resolve_plugin_source(
    storage: &dyn StorageBackend,
    tenant_id: &orch8_types::ids::TenantId,
    name: &str,
    expected_type: PluginType,
) -> Option<String> {
    resolve_plugin(storage, tenant_id, name, expected_type)
        .await
        .map(|plugin| plugin.source)
}

pub(crate) async fn resolve_plugin(
    storage: &dyn StorageBackend,
    tenant_id: &orch8_types::ids::TenantId,
    name: &str,
    expected_type: PluginType,
) -> Option<orch8_types::plugin::PluginDef> {
    if expected_type == PluginType::Wasm
        && name.starts_with(orch8_types::plugin::WASM_ARTIFACT_SOURCE_PREFIX)
    {
        orch8_types::plugin::WasmArtifactDigest::from_source(name).ok()??;
        return Some(orch8_types::plugin::PluginDef {
            name: name.into(),
            plugin_type: PluginType::Wasm,
            source: name.into(),
            tenant_id: tenant_id.to_string(),
            enabled: true,
            config: serde_json::Value::Null,
            description: None,
            created_at: chrono::DateTime::UNIX_EPOCH,
            updated_at: chrono::DateTime::UNIX_EPOCH,
        });
    }
    let plugin = match storage.get_plugin(Some(tenant_id), name).await {
        Ok(Some(p)) => p,
        Ok(None) => return None,
        Err(e) => {
            tracing::warn!(plugin = %name, error = %e, "failed to resolve plugin source");
            return None;
        }
    };
    if plugin.enabled && plugin.plugin_type == expected_type {
        Some(plugin)
    } else {
        None
    }
}

/// Called when an external worker permanently fails a task in an execution tree.
/// Marks the corresponding execution node as failed.
pub async fn fail_external_step_node(
    storage: &dyn StorageBackend,
    instance_id: InstanceId,
    block_id: &orch8_types::ids::BlockId,
) -> Result<(), EngineError> {
    let tree = storage.get_execution_tree(instance_id).await?;
    if let Some(node) = tree.iter().find(|n| {
        n.block_id == *block_id && matches!(n.state, NodeState::Running | NodeState::Waiting)
    }) {
        evaluator::fail_node(storage, node.id).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use orch8_storage::{
        AdminStore, ExecutionTreeStore, InstanceStore, OutputStore, WorkerStore,
        sqlite::SqliteStorage,
    };
    use orch8_types::continuity::{
        RuntimeCapabilities, RuntimeConnectivity, RuntimeId, RuntimeKind, RuntimeTrustLevel,
    };
    use orch8_types::execution::{BlockType, ExecutionNode};
    use orch8_types::ids::*;
    use orch8_types::instance::{InstanceState, Priority, TaskInstance};
    use orch8_types::plugin::PluginType;
    use serde_json::json;

    #[test]
    fn asl_worker_timeout_rejects_invalid_values_and_caps_heartbeat_deadlines() {
        let envelope = |seconds| {
            json!({"$asl_timeout": {"seconds": seconds, "params": {"$asl_heartbeat": {
                "seconds": 5, "params": {"$asl_callback": {"params": {"token": {"$asl_task_token": true}}}}
            }}}})
        };
        let step: StepDef = serde_json::from_value(json!({
            "id": "callback", "handler": "worker", "params": envelope(json!("{{data.seconds}}"))
        }))
        .unwrap();
        assert!(requires_asl_worker(&step));
        for invalid in [
            json!(null),
            json!("8"),
            json!(1.5),
            json!(0),
            json!(u64::MAX),
        ] {
            assert!(
                matches!(asl_worker_input(&step, envelope(invalid)), Err(RemoteDispatchRejected(message)) if message.contains("positive integer"))
            );
        }
        assert!(
            matches!(asl_worker_input(&step, envelope(json!(5))), Err(RemoteDispatchRejected(message)) if message.contains("less than"))
        );
        let input = asl_worker_input(&step, envelope(json!(8))).unwrap();
        assert_eq!(input.params, json!({"token":null}));
        assert_eq!(input.timeout_ms, Some(8000));
        assert_eq!(input.heartbeat_timeout_secs, Some(5));
        assert!(
            matches!(input.callback_paths.unwrap().as_slice(), [orch8_types::worker::CallbackParameter::Token(path)] if path == "/token")
        );
    }

    async fn mk_storage() -> SqliteStorage {
        SqliteStorage::in_memory().await.unwrap()
    }

    fn mk_instance(id: InstanceId) -> TaskInstance {
        let now = Utc::now();
        TaskInstance {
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
            metadata: json!({}),
            context: {
                let mut context = ExecutionContext::default();
                context.runtime.run_id = Some(uuid::Uuid::now_v7().to_string());
                context
            },
            concurrency_key: None,
            max_concurrency: None,
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: now,
            updated_at: now,
        }
    }

    fn mk_node(instance_id: InstanceId, block_id: &str, state: NodeState) -> ExecutionNode {
        ExecutionNode {
            id: ExecutionNodeId::new(),
            instance_id,
            parent_id: None,
            block_id: BlockId::new(block_id),
            block_type: BlockType::Step,
            state,
            branch_index: None,
            started_at: None,
            completed_at: None,
        }
    }

    // ------------------------------------------------------------------
    // dispatch_plugin
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn dispatch_plugin_success_saves_output_and_completes_node() {
        let s = mk_storage().await;
        let inst = mk_instance(InstanceId::new());
        s.create_instance(&inst).await.unwrap();

        let node = mk_node(inst.id, "step1", NodeState::Running);
        s.create_execution_node(&node).await.unwrap();

        let result = dispatch_plugin(
            &s,
            &node,
            0,
            || async { Ok(json!({"result": "success"})) },
            None,
        )
        .await
        .unwrap();

        assert!(result, "dispatch_plugin should return true on success");

        let tree = s.get_execution_tree(inst.id).await.unwrap();
        assert_eq!(tree[0].state, NodeState::Completed);

        let output = s
            .get_block_output(inst.id, &BlockId::new("step1"))
            .await
            .unwrap();
        assert!(output.is_some());
        assert_eq!(output.unwrap().output["result"], "success");
    }

    #[tokio::test]
    async fn dispatch_plugin_permanent_error_fails_node_and_saves_error_output() {
        let s = mk_storage().await;
        let inst = mk_instance(InstanceId::new());
        s.create_instance(&inst).await.unwrap();

        let node = mk_node(inst.id, "step_fail", NodeState::Running);
        s.create_execution_node(&node).await.unwrap();

        let result = dispatch_plugin(
            &s,
            &node,
            0,
            || async {
                Err(orch8_types::error::StepError::Permanent {
                    message: "boom".into(),
                    details: None,
                })
            },
            None,
        )
        .await
        .unwrap();

        assert!(!result, "dispatch_plugin should return false on error");

        let tree = s.get_execution_tree(inst.id).await.unwrap();
        assert_eq!(tree[0].state, NodeState::Failed);

        let output = s
            .get_block_output(inst.id, &BlockId::new("step_fail"))
            .await
            .unwrap();
        assert!(output.is_some());
        let out = output.unwrap();
        assert_eq!(out.output["__error__"], true);
        assert_eq!(out.output["message"], "boom");
        assert_eq!(out.output["retryable"], false);
    }

    #[tokio::test]
    async fn dispatch_plugin_retryable_error_marks_retryable_in_output() {
        let s = mk_storage().await;
        let inst = mk_instance(InstanceId::new());
        s.create_instance(&inst).await.unwrap();

        let node = mk_node(inst.id, "step_retry", NodeState::Running);
        s.create_execution_node(&node).await.unwrap();

        let result = dispatch_plugin(
            &s,
            &node,
            1,
            || async {
                Err(orch8_types::error::StepError::Retryable {
                    message: "timeout".into(),
                    details: Some(json!({"code": 504})),
                })
            },
            None,
        )
        .await
        .unwrap();

        assert!(!result);
        let output = s
            .get_block_output(inst.id, &BlockId::new("step_retry"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(output.output["retryable"], true);
        assert_eq!(output.output["details"]["code"], 504);
        assert_eq!(output.attempt, 1);
    }

    // ------------------------------------------------------------------
    // complete_external_step_node / fail_external_step_node
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn complete_external_step_node_marks_waiting_node_completed() {
        let s = mk_storage().await;
        let inst = mk_instance(InstanceId::new());
        s.create_instance(&inst).await.unwrap();

        let node = mk_node(inst.id, "ext_step", NodeState::Waiting);
        s.create_execution_node(&node).await.unwrap();

        complete_external_step_node(&s, inst.id, &BlockId::new("ext_step"))
            .await
            .unwrap();

        let tree = s.get_execution_tree(inst.id).await.unwrap();
        assert_eq!(tree[0].state, NodeState::Completed);
    }

    #[tokio::test]
    async fn fail_external_step_node_marks_waiting_node_failed() {
        let s = mk_storage().await;
        let inst = mk_instance(InstanceId::new());
        s.create_instance(&inst).await.unwrap();

        let node = mk_node(inst.id, "ext_step", NodeState::Waiting);
        s.create_execution_node(&node).await.unwrap();

        fail_external_step_node(&s, inst.id, &BlockId::new("ext_step"))
            .await
            .unwrap();

        let tree = s.get_execution_tree(inst.id).await.unwrap();
        assert_eq!(tree[0].state, NodeState::Failed);
    }

    #[tokio::test]
    async fn complete_external_step_node_noop_when_no_matching_node() {
        let s = mk_storage().await;
        let inst = mk_instance(InstanceId::new());
        s.create_instance(&inst).await.unwrap();

        // Node exists but already completed — should be skipped
        let node = mk_node(inst.id, "done_step", NodeState::Completed);
        s.create_execution_node(&node).await.unwrap();

        complete_external_step_node(&s, inst.id, &BlockId::new("done_step"))
            .await
            .unwrap();

        let tree = s.get_execution_tree(inst.id).await.unwrap();
        assert_eq!(tree[0].state, NodeState::Completed);
    }

    #[tokio::test]
    async fn fail_external_step_node_noop_for_nonexistent_block_id() {
        let s = mk_storage().await;
        let inst = mk_instance(InstanceId::new());
        s.create_instance(&inst).await.unwrap();

        // No nodes at all for this instance
        fail_external_step_node(&s, inst.id, &BlockId::new("ghost"))
            .await
            .unwrap();
    }

    // ------------------------------------------------------------------
    // resolve_plugin_source
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn resolve_plugin_source_returns_source_for_enabled_plugin() {
        use orch8_types::plugin::PluginDef;
        let s = mk_storage().await;
        let plugin = PluginDef {
            name: "my-plugin".into(),
            tenant_id: String::new(),
            plugin_type: PluginType::Wasm,
            source: "/path/to/plugin.wasm".into(),
            config: json!({}),
            description: None,
            enabled: true,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        s.create_plugin(&plugin).await.unwrap();

        let source = resolve_plugin_source(
            &s,
            &TenantId::unchecked("t1"),
            "my-plugin",
            PluginType::Wasm,
        )
        .await;
        assert_eq!(source, Some("/path/to/plugin.wasm".into()));
    }

    #[tokio::test]
    async fn resolve_plugin_source_returns_none_for_disabled_plugin() {
        use orch8_types::plugin::PluginDef;
        let s = mk_storage().await;
        let plugin = PluginDef {
            name: "disabled-plugin".into(),
            tenant_id: String::new(),
            plugin_type: PluginType::Wasm,
            source: "/path/to/plugin.wasm".into(),
            config: json!({}),
            description: None,
            enabled: false,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        s.create_plugin(&plugin).await.unwrap();

        let source = resolve_plugin_source(
            &s,
            &TenantId::unchecked("t1"),
            "disabled-plugin",
            PluginType::Wasm,
        )
        .await;
        assert_eq!(source, None);
    }

    #[tokio::test]
    async fn resolve_plugin_source_returns_none_for_wrong_type() {
        use orch8_types::plugin::PluginDef;
        let s = mk_storage().await;
        let plugin = PluginDef {
            name: "grpc-plugin".into(),
            tenant_id: String::new(),
            plugin_type: PluginType::Grpc,
            source: "localhost:9090".into(),
            config: json!({}),
            description: None,
            enabled: true,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        s.create_plugin(&plugin).await.unwrap();

        let source = resolve_plugin_source(
            &s,
            &TenantId::unchecked("t1"),
            "grpc-plugin",
            PluginType::Wasm,
        )
        .await;
        assert_eq!(source, None);
    }

    /// ENG-P-N10: another tenant's plugin must not resolve by name.
    #[tokio::test]
    async fn resolve_plugin_source_is_tenant_scoped() {
        use orch8_types::plugin::PluginDef;
        let s = mk_storage().await;
        let plugin = PluginDef {
            name: "tenant-b-plugin".into(),
            tenant_id: "tenant-b".into(),
            plugin_type: PluginType::Wasm,
            source: "/b/plugin.wasm".into(),
            config: json!({}),
            description: None,
            enabled: true,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        s.create_plugin(&plugin).await.unwrap();

        let tenant_a = TenantId::unchecked("tenant-a");
        let tenant_b = TenantId::unchecked("tenant-b");
        assert_eq!(
            resolve_plugin_source(&s, &tenant_a, "tenant-b-plugin", PluginType::Wasm).await,
            None
        );
        assert_eq!(
            resolve_plugin_source(&s, &tenant_b, "tenant-b-plugin", PluginType::Wasm).await,
            Some("/b/plugin.wasm".into())
        );
    }

    #[tokio::test]
    async fn resolve_plugin_source_returns_none_for_unknown_plugin() {
        let s = mk_storage().await;
        let source = resolve_plugin_source(
            &s,
            &TenantId::unchecked("t1"),
            "nonexistent",
            PluginType::Wasm,
        )
        .await;
        assert_eq!(source, None);
    }

    // ------------------------------------------------------------------
    // dispatch_step_to_external_worker
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn dispatch_to_external_worker_creates_task_and_marks_node_waiting() {
        let s = mk_storage().await;
        let inst = mk_instance(InstanceId::new());
        s.create_instance(&inst).await.unwrap();

        let node = mk_node(inst.id, "ext", NodeState::Running);
        s.create_execution_node(&node).await.unwrap();

        let step_def = StepDef {
            id: BlockId::new("ext"),
            handler: "http".into(),
            params: json!({}),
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
            queue_name: Some("my-queue".into()),
            deadline: None,
            on_deadline_breach: None,
            fallback_handler: None,
            cache_key: None,
            output_schema: None,
            when: None,
            compensation: None,
        };

        let result = dispatch_step_to_external_worker(
            &s,
            &inst,
            &node,
            &step_def,
            json!({"url": "https://example.com"}),
            inst.context.clone(),
            0,
            false,
            &prepare_dispatch_fence(
                &s,
                &inst,
                &step_def,
                inst.claimed_at.unwrap(),
                &orch8_storage::worker_invocation::WorkerDispatchSelection::Tree {
                    node_id: node.id,
                },
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .await
        .unwrap();

        assert!(!result, "should return false (no more work this tick)");

        // Node should now be Waiting
        let tree = s.get_execution_tree(inst.id).await.unwrap();
        assert_eq!(tree[0].state, NodeState::Waiting);

        // Worker task should exist
        let tasks = s
            .claim_worker_tasks("http", "test-worker", 10)
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].handler_name, "http");
        assert_eq!(tasks[0].params["url"], "https://example.com");
    }

    #[tokio::test]
    async fn dispatch_persists_runtime_requirements_but_hides_reserved_param_from_worker() {
        let s = mk_storage().await;
        let inst = mk_instance(InstanceId::new());
        s.create_instance(&inst).await.unwrap();
        let node = mk_node(inst.id, "ext", NodeState::Running);
        s.create_execution_node(&node).await.unwrap();
        let step_def = StepDef {
            id: BlockId::new("ext"),
            handler: "render".into(),
            params: json!({}),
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
            queue_name: Some("gpu".into()),
            deadline: None,
            on_deadline_breach: None,
            fallback_handler: None,
            cache_key: None,
            output_schema: None,
            when: None,
            compensation: None,
        };
        let now = Utc::now();
        let capabilities = RuntimeCapabilities {
            delegation_protocol: None,
            runtime_id: RuntimeId::new(),
            kind: RuntimeKind::Desktop,
            trust: RuntimeTrustLevel::Registered,
            handlers: vec!["render".into()],
            plugins: vec!["chrome".into()],
            credentials: Vec::new(),
            regions: vec!["norway".into()],
            hardware: vec!["cuda".into()],
            offline_capable: false,
            connectivity: Some(RuntimeConnectivity::Ethernet),
            battery_percent: None,
            estimated_cost_microunits: None,
            estimated_latency_ms: None,
            draining: false,
            capsule_signing_public_key: None,
            labels: std::collections::BTreeMap::new(),
            observed_at: now,
            expires_at: now + chrono::Duration::minutes(4),
        };

        dispatch_step_to_external_worker(
            &s,
            &inst,
            &node,
            &step_def,
            json!({
                "$runtime": {
                    "handlers": ["render"],
                    "plugins": ["chrome"],
                    "regions": ["norway"],
                    "hardware": ["cuda"]
                },
                "report_id": "q3"
            }),
            inst.context.clone(),
            0,
            false,
            &prepare_dispatch_fence(
                &s,
                &inst,
                &step_def,
                inst.claimed_at.unwrap(),
                &orch8_storage::worker_invocation::WorkerDispatchSelection::Tree {
                    node_id: node.id,
                },
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .await
        .unwrap();

        let tasks = s
            .claim_worker_tasks_matching(
                "render",
                "gpu-worker",
                Some(&inst.tenant_id),
                Some("gpu"),
                &capabilities,
                1,
            )
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].requirements.hardware, ["cuda"]);
        assert_eq!(tasks[0].requirements.regions, ["norway"]);
        assert_eq!(tasks[0].params, json!({"report_id": "q3"}));
    }
}
