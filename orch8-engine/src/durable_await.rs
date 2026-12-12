//! Typed human-input registration and atomic acceptance over `InstanceTx`.
use crate::{control::ExecutionControl, error::EngineError};
use orch8_storage::StorageBackend;
use orch8_types::{
    await_record::{AwaitKind, AwaitMutation, AwaitRecord, AwaitStatus},
    instance::TaskInstance,
    instance_tx::{InstanceChange, InstanceEventKind, InstanceTx, TxExpectation},
    sequence::{HumanInputDef, StepDef},
    signal::Signal,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(crate) const ACTIVATION_KEY: &str = "_orch8_await_activation";

fn stable_id(value: impl serde::Serialize) -> Result<Uuid, EngineError> {
    let digest =
        Sha256::digest(serde_json::to_vec(&value).map_err(orch8_types::error::StorageError::from)?);
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Ok(Uuid::from_bytes(bytes))
}

/// Old direct/unclaimed helpers remain compatible. Production claimed runs
/// always register a typed wait before checking signals or parking.
pub(crate) async fn register(
    storage: &(impl ExecutionControl + ?Sized),
    instance: &TaskInstance,
    step: &StepDef,
    human: &HumanInputDef,
) -> Result<Option<AwaitRecord>, EngineError> {
    let Some(claim) = storage.execution_claim() else {
        return Ok(None);
    };
    let Some(run_id) = instance.context.runtime.run_id.as_ref() else {
        return Ok(None);
    };
    let baseline = instance
        .context
        .runtime
        .current_step_started_at
        .or(instance.context.runtime.started_at)
        .ok_or_else(|| {
            EngineError::InvalidConfig("human gate has no activation baseline".into())
        })?;
    let activation = instance
        .metadata
        .get(ACTIVATION_KEY)
        .and_then(serde_json::Value::as_str)
        .map_or_else(
            || format!("{}:{}", step.id, baseline.timestamp_micros()),
            str::to_owned,
        );
    let current = storage
        .backend()
        .get_current_await(&instance.tenant_id, instance.id, &step.id)
        .await?;
    if let Some(current) = &current
        && current.run_id == *run_id
        && current.activation_id == activation
    {
        return Ok(Some(current.clone()));
    }
    let generation = current
        .as_ref()
        .map_or(Some(1), |prior| prior.generation.checked_add(1))
        .ok_or_else(|| EngineError::InvalidConfig("await generation exhausted".into()))?;
    let id = stable_id((
        &instance.tenant_id,
        instance.id,
        run_id,
        &step.id,
        &activation,
        generation,
    ))?;
    let deadline_at = human.timeout.map(|timeout| {
        baseline + chrono::Duration::from_std(timeout).unwrap_or(chrono::Duration::days(365))
    });
    let record = AwaitRecord {
        id,
        tenant_id: instance.tenant_id.clone(),
        instance_id: instance.id,
        run_id: run_id.clone(),
        block_id: step.id.clone(),
        activation_id: activation,
        generation,
        kind: AwaitKind::HumanInput,
        status: AwaitStatus::Pending,
        registered_at: baseline,
        deadline_at,
        resolved_at: None,
        signal_id: None,
    };
    storage.backend().apply_instance_tx(&InstanceTx {
        instance_id: instance.id, tenant_id: instance.tenant_id.clone(), operation_id: id,
        expect: TxExpectation::State(orch8_types::instance::InstanceState::Running),
        expected_updated_at: None, claim_token: Some(claim.token),
        changes: vec![InstanceChange::Await(AwaitMutation::Register(record.clone()))],
        events: vec![(InstanceEventKind::AwaitRegistered, serde_json::json!({"await_id":id,"generation":generation,"block_id":step.id,"activation_id":record.activation_id}))],
    }).await?;
    Ok(Some(record))
}

pub(crate) fn matches_response(record: &AwaitRecord, signal: &Signal) -> bool {
    let id = signal
        .payload
        .get("await_id")
        .and_then(serde_json::Value::as_str);
    let generation = signal
        .payload
        .get("await_generation")
        .and_then(serde_json::Value::as_u64);
    match (id, generation) {
        (Some(id), Some(generation)) => {
            id == record.id.to_string() && generation == record.generation
        }
        // Legacy queued responses must belong to this activation's time range.
        (None, None) => signal.created_at >= record.registered_at,
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn accept(
    storage: &(impl ExecutionControl + ?Sized),
    instance: &TaskInstance,
    record: &AwaitRecord,
    store_key: &str,
    value: &str,
    mut output: orch8_types::output::BlockOutput,
    signal: Option<&Signal>,
) -> Result<(), EngineError> {
    let claim = storage.execution_claim().ok_or(EngineError::ClaimLost {
        instance_id: instance.id,
    })?;
    if record.status == AwaitStatus::Resolved && record.signal_id == signal.map(|s| s.id) {
        return Ok(());
    }
    let operation = signal.map_or_else(|| stable_id((record.id, "resolve")), |s| Ok(s.id))?;
    output.id = operation;
    // Stable identities/timestamps make an identical retry the same command.
    output.created_at = signal.map_or(record.registered_at, |s| s.created_at);
    storage.backend().apply_instance_tx(&InstanceTx {
        instance_id: instance.id, tenant_id: instance.tenant_id.clone(), operation_id: operation,
        expect: TxExpectation::State(orch8_types::instance::InstanceState::Running),
        expected_updated_at: None, claim_token: Some(claim.token),
        changes: vec![
            InstanceChange::Await(AwaitMutation::Resolve { id:record.id, generation:record.generation, status:AwaitStatus::Resolved, signal_id:signal.map(|s|s.id), resolved_at:output.created_at }),
            InstanceChange::Output(output),
            InstanceChange::MergeContextData { key:store_key.into(), value:serde_json::Value::String(value.into()) },
        ],
        events: vec![(InstanceEventKind::AwaitResolved, serde_json::json!({"await_id":record.id,"generation":record.generation,"signal_id":signal.map(|s|s.id)}))],
    }).await?;
    Ok(())
}

pub(crate) async fn expire(
    storage: &(impl ExecutionControl + ?Sized),
    instance: &TaskInstance,
    record: &AwaitRecord,
    step: &StepDef,
    human: &HumanInputDef,
) -> Result<(), EngineError> {
    if record.status != AwaitStatus::Pending {
        return Ok(());
    }
    let claim = storage.execution_claim().ok_or(EngineError::ClaimLost {
        instance_id: instance.id,
    })?;
    let at = record.deadline_at.unwrap_or(record.registered_at);
    let mut changes = vec![InstanceChange::Await(AwaitMutation::Resolve {
        id: record.id,
        generation: record.generation,
        status: AwaitStatus::TimedOut,
        signal_id: None,
        resolved_at: at,
    })];
    let escalation = human.escalation_handler.as_ref();
    let output = orch8_types::output::BlockOutput {
        id:stable_id((record.id,"timeout-output"))?,instance_id:instance.id,block_id:step.id.clone(),
        output:escalation.map_or_else(|| serde_json::json!({"_error":"human input timed out","_await_id":record.id}), |handler| serde_json::json!({"_escalated":true,"_escalation_handler":handler,"_timeout_seconds":human.timeout.map(|v|v.as_secs())})),
        output_ref:if escalation.is_some() { None } else { Some("__error__".into()) },
        output_size:0,attempt:0,created_at:at,
    };
    changes.push(InstanceChange::Output(output));
    if escalation.is_none() {
        changes.push(InstanceChange::State {
            state: orch8_types::instance::InstanceState::Failed,
            next_fire_at: None,
        });
    } else if let Some(node) = instance
        .metadata
        .get(ACTIVATION_KEY)
        .and_then(serde_json::Value::as_str)
        .and_then(|activation| activation.split(':').next())
        .and_then(|node| Uuid::parse_str(node).ok())
    {
        changes.push(InstanceChange::CompleteNode(
            orch8_types::ids::ExecutionNodeId::from_uuid(node),
        ));
    } else if instance.metadata.get(ACTIVATION_KEY).is_none() {
        // Flat gates are rescheduled with their persisted escalation output.
        // Tree gates keep the aggregate Running and finish this node from the
        // same durable output; a restart observes it before checking the gate.
        changes.push(InstanceChange::State {
            state: orch8_types::instance::InstanceState::Scheduled,
            next_fire_at: Some(at),
        });
    }
    storage
        .backend()
        .apply_instance_tx(&InstanceTx {
            instance_id: instance.id,
            tenant_id: instance.tenant_id.clone(),
            operation_id: stable_id((record.id, "timeout"))?,
            expect: TxExpectation::State(orch8_types::instance::InstanceState::Running),
            expected_updated_at: None,
            claim_token: Some(claim.token),
            changes,
            events: vec![(
                InstanceEventKind::AwaitResolved,
                serde_json::json!({"await_id":record.id,"status":"timed_out"}),
            )],
        })
        .await?;
    Ok(())
}

/// Bind legacy HTTP responses before encryption/enqueue. Explicit identities
/// are left untouched and checked against the durable record on consumption.
pub async fn stamp_response(
    storage: &dyn StorageBackend,
    instance: &TaskInstance,
    signal: &mut Signal,
) -> Result<(), EngineError> {
    let orch8_types::signal::SignalType::Custom(name) = &signal.signal_type else {
        return Ok(());
    };
    let Some(block) = name.strip_prefix("human_input:") else {
        return Ok(());
    };
    let Some(payload) = signal.payload.as_object_mut() else {
        return Ok(());
    };
    if payload.contains_key("await_id") || payload.contains_key("await_generation") {
        return Ok(());
    }
    if let Some(record) = storage
        .get_current_await(
            &instance.tenant_id,
            instance.id,
            &orch8_types::ids::BlockId::new(block),
        )
        .await?
    {
        payload.insert("await_id".into(), serde_json::json!(record.id));
        payload.insert(
            "await_generation".into(),
            serde_json::json!(record.generation),
        );
    }
    Ok(())
}

#[cfg(test)]
#[path = "durable_await_tests.rs"]
mod tests;
