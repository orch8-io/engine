//! Fused flat execution for certified storage-free builtins with literal input.
//! Rich features and arbitrary native handlers use the full ordinary path.
use super::{InstanceRunCtx, InstanceState};
use crate::{error::EngineError, handlers::StepContext};
use orch8_storage::flat_step::{FlatFinish, FlatPrepare, FlatPrepared};
use orch8_types::{
    ids::BlockId,
    instance::TaskInstance,
    output::BlockOutput,
    sequence::{BlockDefinition, SequenceDefinition, StepDef},
};
use serde_json::json;
use std::sync::Arc;
use tracing::Instrument;

fn eligible(ctx: &InstanceRunCtx<'_>, step: &StepDef) -> bool {
    if ctx.handlers.storage_free_builtin(&step.handler).is_none()
        || !step.cancellable
        || step.params.get("_self_modify").is_some()
        || crate::template::contains_template(&step.params)
        || !orch8_types::worker::credential_reference_ids(&step.params).is_empty()
        || step
            .params
            .get(orch8_types::worker::RUNTIME_REQUIREMENTS_PARAM)
            .is_some()
        || crate::handlers::step_dispatch::requires_asl_worker(step)
    {
        return false;
    }
    // A positive whitelist makes future DSL features take the established path.
    let Ok(value) = serde_json::to_value(step) else {
        return false;
    };
    if !value.as_object().is_some_and(|fields| {
        fields
            .keys()
            .all(|key| matches!(key.as_str(), "id" | "handler" | "params" | "cancellable"))
    }) {
        return false;
    }
    let size = serde_json::to_vec(&step.params).map_or(usize::MAX, |v| v.len().saturating_add(64));
    size <= 65_536 && (ctx.externalize_threshold == 0 || size <= ctx.externalize_threshold as usize)
}

/// `None` resumes the ordinary loop, carrying all already committed block IDs.
#[allow(clippy::too_many_lines)]
pub(super) async fn execute(
    ctx: &InstanceRunCtx<'_>,
    instance: &TaskInstance,
    sequence: &SequenceDefinition,
    blocks: &[BlockDefinition],
    completed: &mut Vec<BlockId>,
) -> Result<Option<bool>, EngineError> {
    if instance.sub_tenant.is_some()
        || instance.budget.is_some()
        || sequence.interceptors.is_some()
        || sequence.placement.is_some()
        || instance.metadata.get("_debug_breakpoints").is_some()
        || !blocks
            .iter()
            .all(|b| matches!(b, BlockDefinition::Step(step) if eligible(ctx, step)))
    {
        return Ok(None);
    }
    let Some(run_id) = instance.context.runtime.run_id.as_ref() else {
        return Ok(None);
    };
    for block in blocks {
        let BlockDefinition::Step(step) = block else {
            unreachable!()
        };
        if completed.binary_search(&step.id).is_ok() {
            continue;
        }
        if super::lease_presumed_lost(ctx) {
            super::hand_back_after_lease_loss(ctx, instance.id).await;
            return Ok(Some(false));
        }
        let scope = crate::circuit_breaker::breaker_scope(&step.handler, &step.params);
        let breaker_tracked = crate::circuit_breaker::is_breaker_tracked(&step.handler);
        // Admission must precede the first durable write. The ordinary path
        // owns cooldown scheduling and must not inherit a leaked sentinel.
        if breaker_tracked
            && let Some(breaker) = ctx.handlers.circuit_breakers()
            && breaker.check(&instance.tenant_id, &scope).is_err()
        {
            return Ok(None);
        }
        // Keep one lease for this bounded, storage-free invocation, not across
        // arbitrary handlers or the complete workflow. Pool size one is safe.
        let Some(mut run) = ctx.storage.begin_flat_run().await? else {
            return Ok(None);
        };
        let prepare_id = uuid::Uuid::now_v7();
        let sentinel = BlockOutput {
            id: uuid::Uuid::now_v7(),
            instance_id: instance.id,
            block_id: step.id.clone(),
            output: json!({"_sentinel":true,"_handler":step.handler}),
            output_ref: Some("__in_progress__".into()),
            output_size: 0,
            attempt: 0,
            created_at: chrono::Utc::now(),
        };
        let request = FlatPrepare {
            operation_id: prepare_id,
            tenant_id: instance.tenant_id.clone(),
            instance_id: instance.id,
            claim_token: ctx.claim_token,
            run_id: run_id.clone(),
            metadata: instance.metadata.clone(),
            sentinel: sentinel.clone(),
            now: ctx.clock.now(),
            event: json!({"source":"fused_flat","block_id":step.id}),
            sentinel_event: json!({"source":"fused_flat","block_id":step.id,"output_id":sentinel.id,"sentinel":true}),
        };
        let context = match run.prepare(&request).await? {
            FlatPrepared::Ready(context) => context,
            FlatPrepared::Completed => {
                if let Err(pos) = completed.binary_search(&step.id) {
                    completed.insert(pos, step.id.clone());
                }
                continue;
            }
            FlatPrepared::Unsupported => return Ok(None),
            FlatPrepared::Lost => {
                return Err(EngineError::ClaimLost {
                    instance_id: instance.id,
                });
            }
        };
        let handler = ctx
            .handlers
            .storage_free_builtin(&step.handler)
            .expect("qualification retained immutable registry identity");
        let span = tracing::info_span!("orch8.step",instance_id=%instance.id,block_id=%step.id,
            handler=%step.handler,tenant_id=%instance.tenant_id,attempt=0);
        crate::metrics::inc(crate::metrics::STEPS_EXECUTED);
        let output = handler(StepContext {
            effect_admission: None,
            claim_token: Some(ctx.claim_token),
            instance_id: instance.id,
            tenant_id: instance.tenant_id.clone(),
            block_id: step.id.clone(),
            params: step.params.clone(),
            context: Arc::new(*context),
            attempt: 0,
            storage: ctx.storage.clone(),
            wait_for_input: None,
        })
        .instrument(span)
        .await
        .map_err(|error| EngineError::StepFailed {
            instance_id: instance.id,
            block_id: step.id.clone(),
            message: error.to_string(),
            retryable: false,
            details: None,
        })?;
        let output_id = uuid::Uuid::now_v7();
        let block_output = BlockOutput {
            id: output_id,
            instance_id: instance.id,
            block_id: step.id.clone(),
            output_size: u32::try_from(
                serde_json::to_vec(&output)
                    .map_err(orch8_types::error::StorageError::Serialization)?
                    .len(),
            )
            .unwrap_or(u32::MAX),
            output,
            output_ref: None,
            attempt: 0,
            created_at: chrono::Utc::now(),
        };
        let command = FlatFinish {
            operation_id: output_id,
            prepare_operation_id: prepare_id,
            tenant_id: instance.tenant_id.clone(),
            instance_id: instance.id,
            claim_token: ctx.claim_token,
            run_id: run_id.clone(),
            sentinel_id: sentinel.id,
            output: block_output,
            max_steps: ctx.max_steps_per_instance,
            now: ctx.clock.now(),
            output_event: json!({"source":"fused_flat","block_id":step.id,"output_id":output_id}),
            context_event: json!({"source":"fused_flat","step_count_incremented":true}),
            sentinel_removed_event: json!({"source":"fused_flat","block_id":step.id,"output_id":sentinel.id,"sentinel":true}),
            yield_event: json!({"source":"fused_flat","from":"running","to":"scheduled"}),
        };
        let result = run.finish(&command).await.map_err(|error| match error {
            orch8_types::error::StorageError::Conflict(ref message)
                if message == "flat step execution claim changed" =>
            {
                EngineError::ClaimLost {
                    instance_id: instance.id,
                }
            }
            error => EngineError::Storage(error),
        })?;
        drop(run); // No later control/terminal/handler API may inherit this lease.
        if breaker_tracked && let Some(breaker) = ctx.handlers.circuit_breakers() {
            breaker.record_success(&instance.tenant_id, &scope);
        }
        if let Err(pos) = completed.binary_search(&step.id) {
            completed.insert(pos, step.id.clone());
        }
        if ctx.max_steps_per_instance > 0 && result.total_steps > ctx.max_steps_per_instance {
            crate::lifecycle::transition_claimed_instance(
                ctx.storage.as_ref(),
                instance.id,
                Some(&instance.tenant_id),
                ctx.claim_token,
                InstanceState::Running,
                InstanceState::Failed,
                None,
            )
            .await?;
            return Ok(Some(false));
        }
        if result.yielded {
            return Ok(Some(false));
        }
    }
    Ok(Some(true))
}
