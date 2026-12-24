//! Validation and stable identities shared by transactional backends.
use orch8_types::{
    error::StorageError,
    instance_tx::{InstanceChange, InstanceTx},
};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

pub(crate) fn fingerprint(command: &InstanceTx) -> Result<String, StorageError> {
    let serialized = validate(command)?;
    let mut result = String::with_capacity(64);
    for byte in Sha256::digest(&serialized) {
        let _ = write!(result, "{byte:02x}");
    }
    Ok(result)
}

pub(crate) fn validate(command: &InstanceTx) -> Result<Vec<u8>, StorageError> {
    let serialized = serde_json::to_vec(command)?;
    if command.changes.is_empty()
        || command.changes.len() > 256
        || command.events.is_empty()
        || command.events.len() > 256
        || serialized.len() > 8 * 1024 * 1024
    {
        return Err(StorageError::Constraint(
            "instance transaction exceeds bounds or has no changes/events".into(),
        ));
    }
    if command
        .changes
        .iter()
        .filter(|change| {
            matches!(
                change,
                InstanceChange::State { .. }
                    | InstanceChange::Resume { .. }
                    | InstanceChange::RetryFailed { .. }
            )
        })
        .count()
        > 1
    {
        return Err(StorageError::Constraint(
            "a command may contain only one state change".into(),
        ));
    }
    if command
        .changes
        .iter()
        .any(|change| matches!(change, InstanceChange::RetryFailed { .. }))
        && command.changes.iter().any(|change| {
            !matches!(
                change,
                InstanceChange::RetryFailed { .. } | InstanceChange::Audit(_)
            )
        })
    {
        return Err(StorageError::Constraint(
            "failed-run retry only accepts an accompanying audit entry".into(),
        ));
    }
    for change in &command.changes {
        match change {
            InstanceChange::Context(_) | InstanceChange::Resume { .. }
                if command.expected_updated_at.is_none()
                    && !matches!(
                        command.expect,
                        orch8_types::instance_tx::TxExpectation::Version(_)
                    ) =>
            {
                return Err(StorageError::Constraint(
                    "snapshot replacement requires a version or updated_at expectation".into(),
                ));
            }
            InstanceChange::Audit(entry)
                if entry.instance_id != command.instance_id
                    || entry.tenant_id != command.tenant_id =>
            {
                return Err(StorageError::Constraint(
                    "audit belongs to another instance/tenant".into(),
                ));
            }
            InstanceChange::Webhooks(entries)
                if entries.len() > 256
                    || entries.iter().any(|entry| {
                        entry.instance_id != Some(command.instance_id.into_uuid())
                    }) =>
            {
                return Err(StorageError::Constraint(
                    "webhook belongs to another instance or exceeds bounds".into(),
                ));
            }

            InstanceChange::Output(output) if output.instance_id != command.instance_id => {
                return Err(StorageError::Constraint(
                    "output belongs to another instance".into(),
                ));
            }
            InstanceChange::Resume {
                blocks, signals, ..
            } if blocks.len() > 4096
                || signals.len() > 256
                || signals.iter().any(|s| s.instance_id != command.instance_id) =>
            {
                return Err(StorageError::Constraint(
                    "invalid resume scope or bounds".into(),
                ));
            }
            InstanceChange::DeliverSignals(ids) if ids.len() > 256 => {
                return Err(StorageError::Constraint(
                    "signal delivery exceeds bounds".into(),
                ));
            }
            _ => {}
        }
    }
    Ok(serialized)
}

pub(super) fn is_audited_operator_stop(changes: &[InstanceChange]) -> bool {
    use orch8_types::instance::InstanceState;
    let Some(next_state) = changes.iter().find_map(|change| match change {
        InstanceChange::State {
            state: state @ (InstanceState::Cancelled | InstanceState::Paused),
            next_fire_at: None,
        } => Some(state.to_string()),
        _ => None,
    }) else {
        return false;
    };
    changes.iter().all(|change| {
        matches!(
            change,
            InstanceChange::State { .. }
                | InstanceChange::Audit(_)
                | InstanceChange::Webhooks(_)
                | InstanceChange::DeliverSignals(_)
        )
    }) && changes.iter().any(|change| {
        matches!(change, InstanceChange::Audit(entry)
            if entry.event_type == "state_transition"
                && entry.from_state.as_deref() == Some("running")
                && entry.to_state.as_deref() == Some(next_state.as_str()))
    })
}

/// Compatibility command for the historical output-and-state method family.
pub(crate) struct OutputTransition<'a> {
    pub output: &'a orch8_types::output::BlockOutput,
    pub expected_state: Option<orch8_types::instance::InstanceState>,
    pub state: orch8_types::instance::InstanceState,
    pub next_fire_at: Option<chrono::DateTime<chrono::Utc>>,
    pub claim_token: Option<chrono::DateTime<chrono::Utc>>,
    pub context: Option<&'a orch8_types::context::ExecutionContext>,
    pub node_id: Option<orch8_types::ids::ExecutionNodeId>,
}

pub(crate) async fn output_transition(
    storage: &dyn crate::StorageBackend,
    command: OutputTransition<'_>,
) -> Result<bool, StorageError> {
    use orch8_types::{
        instance::InstanceState,
        instance_tx::{InstanceEventKind, TxExpectation},
    };
    let Some(snapshot) = storage.get_instance(command.output.instance_id).await? else {
        return Ok(false);
    };
    if snapshot.state.is_terminal()
        || snapshot.state == InstanceState::Paused
        || command
            .expected_state
            .is_some_and(|state| state != snapshot.state)
        || (snapshot.state == InstanceState::Running && command.claim_token.is_none())
    {
        return Ok(false);
    }
    let mut changes = vec![InstanceChange::Output(command.output.clone())];
    if let Some(context) = command.context {
        changes.push(InstanceChange::Context(context.clone()));
    }
    if let Some(node) = command.node_id {
        changes.push(InstanceChange::CompleteNode(node));
    }
    changes.push(InstanceChange::State {
        state: command.state,
        next_fire_at: command.next_fire_at,
    });
    let tx = InstanceTx {
        instance_id: snapshot.id,
        tenant_id: snapshot.tenant_id,
        operation_id: uuid::Uuid::now_v7(),
        expect: TxExpectation::State(snapshot.state),
        expected_updated_at: Some(snapshot.updated_at),
        claim_token: command.claim_token,
        changes,
        events: vec![
            (
                InstanceEventKind::OutputSaved,
                serde_json::json!({"block_id":command.output.block_id,"output_id":command.output.id}),
            ),
            (
                InstanceEventKind::StateChanged,
                serde_json::json!({"from":snapshot.state,"to":command.state}),
            ),
        ],
    };
    match storage.apply_instance_tx(&tx).await {
        Ok(_) => Ok(true),
        Err(StorageError::Conflict(message))
            if message == "instance expectation or execution claim changed" =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}
