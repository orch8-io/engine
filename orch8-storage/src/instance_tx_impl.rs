// Included by each SQL backend after its small encoding/locking adapter.
use chrono::Utc;
use orch8_types::instance_tx::{
    InstanceChange, InstanceEvent, InstanceTx, InstanceTxResult, TxExpectation,
};
use orch8_types::{
    error::StorageError,
    ids::{InstanceId, TenantId},
};
use sqlx::Row as _;

#[allow(clippy::too_many_lines)] // All commands share this one explicit SQL transaction boundary.
pub(super) async fn apply(
    store: &Store,
    command: &InstanceTx,
    fingerprint: &str,
) -> Result<InstanceTxResult, StorageError> {
    super::release_activation::require(store).await?;
    let _ = crate::instance_tx::validate(command)?;
    let mut tx = begin(store).await?;
    let outcome: Result<InstanceTxResult, StorageError> = async {
    // Receipts are immutable and scoped by tenant, physical instance and
    // logical operation. A committed result remains replayable after handoff,
    // retirement or archival without authorizing another mutation.
    if let Some(result) = replay_on(&mut tx, command, fingerprint).await? {
        return Ok(result);
    }
    let locally_owned = lock_authority(&mut tx, &command.tenant_id, command.instance_id).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(lock_sql()))
        .bind(db_id(command.instance_id.into_uuid())).bind(command.tenant_id.as_str())
        .fetch_optional(&mut *tx).await?;
    // A competing copy may have committed while this command waited for its
    // authority/native locks. Recheck before rejecting the now-stale command.
    if let Some(result) = replay_on(&mut tx, command, fingerprint).await? {
        return Ok(result);
    }
    let row = row.ok_or_else(|| StorageError::NotFound { entity: "instance", id: command.instance_id.to_string() })?;
    if !locally_owned || !native_writable(&mut tx, &command.tenant_id, command.instance_id).await? {
        return Err(StorageError::Conflict("instance no longer has local writable authority".into()));
    }
    let instance = decode_instance(&row)?;
    let head: Option<(i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(sql(
        "SELECT version,sequence FROM instance_tx_heads WHERE instance_id=?1")))
        .bind(db_id(command.instance_id.into_uuid())).fetch_optional(&mut *tx).await?;
    let (_, mut sequence) = head.unwrap_or((0,0));
    let version: i64 = row.try_get("mutation_version")?;
    let expected = match &command.expect {
        TxExpectation::State(state) => *state == instance.state,
        TxExpectation::Run { state, run_id } => *state == instance.state && run_id == &instance.context.runtime.run_id,
        TxExpectation::NotTerminal => !instance.state.is_terminal(),
        TxExpectation::Version(value) => u64::try_from(version).ok() == Some(*value),
    };
    if !expected || command.expected_updated_at.is_some_and(|v| v != instance.updated_at)
        || command.claim_token.is_some_and(|v| instance.claimed_at != Some(v))
        || (instance.state == orch8_types::instance::InstanceState::Running && command.claim_token.is_none()
            && !crate::instance_tx::is_audited_operator_stop(&command.changes)) {
        return Err(StorageError::Conflict("instance expectation or execution claim changed".into()));
    }
    sqlx::query(sqlx::AssertSqlSafe(sql("INSERT INTO instance_tx_active(instance_id) VALUES(?1)")))
        .bind(db_id(command.instance_id.into_uuid())).execute(&mut *tx).await?;
    let mut registrations = None;
    let mut outputs_deleted = 0;
    let mut next_state = instance.state;
    let mut next_fire = instance.next_fire_at;
    let mut next_context = instance.context.clone();
    for change in &command.changes {
        match change {
            InstanceChange::CompleteNode(node) => {
                let updated = sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE execution_tree SET state='completed',completed_at=?3 WHERE id=?1 AND instance_id=?2 AND state NOT IN ('cancelled','failed','skipped')")))
                    .bind(db_id(node.into_uuid())).bind(db_id(command.instance_id.into_uuid())).bind(db_time(Utc::now())).execute(&mut *tx).await?.rows_affected();
                if updated != 1 { return Err(StorageError::Conflict("execution node no longer belongs to instance".into())); }
            }

            InstanceChange::Await(mutation) => { super::await_records::apply_on(&mut tx, &instance, mutation).await?; }
            InstanceChange::MergeContextData { key, value } => {
                if !next_context.data.is_object() { next_context.data = serde_json::json!({}); }
                next_context.data[key] = value.clone();
            }

            InstanceChange::Audit(entry) => { super::audit::append_on(&mut tx, entry).await?; }
            InstanceChange::Webhooks(entries) => { for entry in entries { super::webhook_outbox::park_tx(&mut tx, entry).await?; } }

            InstanceChange::State { state, next_fire_at } => {
                if !instance.state.can_transition_to(*state) && instance.state != *state {
                    return Err(StorageError::Constraint("invalid instance state transition".into()));
                }
                next_state = *state;
                next_fire = *next_fire_at;
            }
            InstanceChange::Context(context) => { next_context = context.clone(); }
            InstanceChange::Deadlines(value) => { registrations = Some(value); }
            InstanceChange::Output(output) => { super::outputs::save_on(&mut tx, output).await?; }
            InstanceChange::RetryFailed { run_id } => {
                if instance.state != orch8_types::instance::InstanceState::Failed {
                    return Err(StorageError::Conflict("can only retry a failed run".into()));
                }
                super::execution_tree::delete_tree_on(&mut tx, command.instance_id).await?;
                outputs_deleted += super::outputs::delete_sentinels_for_instance_on(&mut tx, command.instance_id).await?;
                // Runtime metadata is outside the sealed context data envelope.
                let runtime = &mut next_context.runtime;
                runtime.run_id = Some(run_id.to_string());
                runtime.total_steps_executed = 0;
                runtime.current_step = None;
                runtime.current_step_started_at = None;
                runtime.started_at = None;
                next_state = orch8_types::instance::InstanceState::Scheduled;
                next_fire = Some(Utc::now());
            }
            InstanceChange::DeliverSignals(signal_ids) => {
                for signal_id in signal_ids {
                    sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE signal_inbox SET delivered=?3,delivered_at=?2 WHERE id=?1 AND delivered=?4")))
                        .bind(db_id(*signal_id)).bind(db_time(Utc::now())).bind(true).bind(false).execute(&mut *tx).await?;
                }
            }
            InstanceChange::CancelAwaits => {
                sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE instance_awaits SET status='cancelled' WHERE instance_id=?1 AND status='pending'")))
                    .bind(db_id(command.instance_id.into_uuid())).execute(&mut *tx).await?;
            }
            InstanceChange::Resume { blocks, context, signals } => {
                if !matches!(instance.state, orch8_types::instance::InstanceState::Failed | orch8_types::instance::InstanceState::Paused | orch8_types::instance::InstanceState::Completed | orch8_types::instance::InstanceState::Cancelled) {
                    return Err(StorageError::Conflict("cannot resume a live instance".into()));
                }
                super::execution_tree::delete_tree_on(&mut tx, command.instance_id).await?;
                for block in blocks {
                    outputs_deleted += sqlx::query(sqlx::AssertSqlSafe(sql("DELETE FROM block_outputs WHERE instance_id=?1 AND block_id=?2")))
                        .bind(db_id(command.instance_id.into_uuid())).bind(block.as_str()).execute(&mut *tx).await?.rows_affected();
                }
                super::continuity::delete_receipts_for_blocks_on(&mut tx, &command.tenant_id, command.instance_id, blocks).await?;
                let block_names: Vec<String> = blocks.iter().map(|block| block.as_str().to_owned()).collect();
                super::workers::cancel_for_blocks_on(&mut tx, command.instance_id.into_uuid(), &block_names).await?;
                supersede_children(&mut tx, command, blocks).await?;
                next_context = context.clone();
                for signal in signals { insert_signal(&mut tx, signal).await?; }
                next_state = orch8_types::instance::InstanceState::Scheduled;
                next_fire = Some(Utc::now());
            }
        }
    }
    let next_deadline = if next_state == orch8_types::instance::InstanceState::Waiting {
        registrations.map_or_else(|| stored_deadline(&row), |values: &Vec<orch8_types::deadline::DeadlineRegistration>| Ok(values.iter().map(|value| value.due_at).min()))?
    } else { None };
    let version = version.checked_add(1).ok_or_else(|| StorageError::Constraint("instance version exhausted".into()))?;
    sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE task_instances SET state=?2,next_fire_at=?3,context=?4,updated_at=?5,mutation_version=?6,deadline_at=?7 WHERE id=?1")))
        .bind(db_id(command.instance_id.into_uuid())).bind(next_state.to_string()).bind(next_fire.map(db_time))
        .bind(encode_context(&next_context)?).bind(db_time(Utc::now())).bind(version).bind(next_deadline.map(db_time)).execute(&mut *tx).await?;
    if next_state.is_terminal() && command.changes.iter().any(|change| matches!(change, InstanceChange::Webhooks(entries) if !entries.is_empty())) {
        sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE terminal_intents SET status='done',claim_token=NULL,lease_until=NULL WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy='webhook'")))
            .bind(command.tenant_id.as_str()).bind(db_id(command.instance_id.into_uuid())).bind(version).execute(&mut *tx).await?;
    }
    if let Some(registrations) = registrations
        && next_state == orch8_types::instance::InstanceState::Waiting {
        super::deadlines::replace_on(&mut tx, command.instance_id, registrations).await?;
    }
    let retrying = command.changes.iter().any(|change| matches!(change, InstanceChange::RetryFailed { .. }));
    if next_state.is_terminal() || retrying {
        super::instances::clear_deferred_cancel(&mut tx, command.instance_id).await?;
    }
    if next_state.is_terminal() || retrying || command.changes.iter().any(|change| matches!(change, InstanceChange::Resume { .. })) {
        super::await_records::cancel_on(&mut tx, command.instance_id).await?;
    }
    if next_state != orch8_types::instance::InstanceState::Waiting {
        super::deadlines::clear_on(&mut tx, command.instance_id).await?;
    }
    let version: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql("SELECT mutation_version FROM task_instances WHERE id=?1")))
        .bind(db_id(command.instance_id.into_uuid())).fetch_one(&mut *tx).await?;
    for (kind, payload) in &command.events {
        sequence = sequence.checked_add(1).ok_or_else(|| StorageError::Constraint("event sequence exhausted".into()))?;
        let event = InstanceEvent { tenant_id: command.tenant_id.clone(), instance_id: command.instance_id,
            sequence: u64::try_from(sequence).map_err(|_| StorageError::Constraint("invalid event sequence".into()))?,
            schema_version: 1, operation_id: command.operation_id, kind: *kind, created_at: Utc::now(), payload: payload.clone() };
        sqlx::query(sqlx::AssertSqlSafe(sql("INSERT INTO instance_events(tenant_id,instance_id,sequence,operation_id,record) VALUES(?1,?2,?3,?4,?5)")))
            .bind(command.tenant_id.as_str()).bind(db_id(command.instance_id.into_uuid())).bind(sequence).bind(db_id(command.operation_id))
            .bind(json(serde_json::to_value(event)?)?).execute(&mut *tx).await?;
    }
    sqlx::query(sqlx::AssertSqlSafe(sql("INSERT INTO instance_tx_heads(instance_id,version,sequence) VALUES(?1,?2,?3) ON CONFLICT(instance_id) DO UPDATE SET version=excluded.version,sequence=excluded.sequence")))
        .bind(db_id(command.instance_id.into_uuid())).bind(version).bind(sequence).execute(&mut *tx).await?;
    let result = InstanceTxResult { version: u64::try_from(version).map_err(|_| StorageError::Constraint("invalid instance version".into()))?,
        last_sequence: u64::try_from(sequence).map_err(|_| StorageError::Constraint("invalid event sequence".into()))?, outputs_deleted, replayed: false };
    sqlx::query(sqlx::AssertSqlSafe(sql("INSERT INTO instance_tx_receipts(tenant_id,instance_id,operation_id,fingerprint,result) VALUES(?1,?2,?3,?4,?5)")))
        .bind(command.tenant_id.as_str()).bind(db_id(command.instance_id.into_uuid())).bind(db_id(command.operation_id))
        .bind(fingerprint).bind(json(serde_json::to_value(&result)?)?).execute(&mut *tx).await?;
    sqlx::query(sqlx::AssertSqlSafe(sql("DELETE FROM instance_tx_active WHERE instance_id=?1")))
        .bind(db_id(command.instance_id.into_uuid())).execute(&mut *tx).await?;
    Ok(result)
    }.await;
    match outcome {
        Ok(result) => {
            tx.commit().await?;
            Ok(result)
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}

async fn replay_on(
    tx: &mut Tx,
    command: &InstanceTx,
    fingerprint: &str,
) -> Result<Option<InstanceTxResult>, StorageError> {
    let receipt: Option<(String, DbJson)> = sqlx::query_as(sqlx::AssertSqlSafe(sql(
        "SELECT fingerprint,result FROM instance_tx_receipts WHERE tenant_id=?1 AND instance_id=?2 AND operation_id=?3")))
        .bind(command.tenant_id.as_str()).bind(db_id(command.instance_id.into_uuid())).bind(db_id(command.operation_id))
        .fetch_optional(&mut **tx).await?;
    let Some((stored, result)) = receipt else {
        return Ok(None);
    };
    if stored != fingerprint {
        return Err(StorageError::Conflict(
            "operation ID reused with a different command".into(),
        ));
    }
    let mut result: InstanceTxResult = serde_json::from_value(open_json(result)?)?;
    result.replayed = true;
    Ok(Some(result))
}

async fn supersede_children(
    tx: &mut Tx,
    command: &InstanceTx,
    blocks: &[orch8_types::ids::BlockId],
) -> Result<(), StorageError> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql(&format!("SELECT id,metadata FROM task_instances WHERE parent_instance_id=?1 AND tenant_id=?2 ORDER BY id{}", child_lock_suffix()))))
        .bind(db_id(command.instance_id.into_uuid())).bind(command.tenant_id.as_str()).fetch_all(&mut **tx).await?;
    for row in rows {
        let mut metadata = open_json(row.try_get::<DbJson, _>("metadata")?)?;
        if metadata
            .get("_parent_block_id")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|b| blocks.iter().any(|w| w.as_str() == b))
        {
            metadata["_superseded"] = serde_json::Value::Bool(true);
            sqlx::query(sqlx::AssertSqlSafe(sql(
                "UPDATE task_instances SET metadata=?2 WHERE id=?1",
            )))
            .bind(row.try_get::<DbId, _>("id")?)
            .bind(json(metadata)?)
            .execute(&mut **tx)
            .await?;
        }
    }
    Ok(())
}

pub(super) async fn events(
    store: &Store,
    tenant: &TenantId,
    id: InstanceId,
    after: u64,
    limit: u32,
) -> Result<Vec<InstanceEvent>, StorageError> {
    let after = i64::try_from(after).map_err(|_| StorageError::InvalidEventCursor)?;
    // Read the cursor bounds and the page from the same statement snapshot.
    // Keep the head independent of retained records, including an empty log.
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql(
        "WITH bounds AS (
            SELECT
                (SELECT MIN(sequence) FROM instance_events
                 WHERE tenant_id=?1 AND instance_id=?2) AS first_sequence,
                COALESCE(
                    (SELECT h.sequence FROM instance_tx_heads h
                     JOIN task_instances i ON i.id=h.instance_id
                     WHERE i.tenant_id=?1 AND i.id=?2),
                    (SELECT MAX(sequence) FROM instance_events
                     WHERE tenant_id=?1 AND instance_id=?2), 0) AS head
        )
        SELECT bounds.first_sequence,bounds.head,page.sequence,page.record
        FROM bounds LEFT JOIN (
            SELECT sequence,record FROM instance_events
            WHERE tenant_id=?1 AND instance_id=?2 AND sequence>?3
            ORDER BY sequence LIMIT ?4
        ) page ON TRUE
        ORDER BY page.sequence",
    )))
    .bind(tenant.as_str())
    .bind(db_id(id.into_uuid()))
    .bind(after)
    .bind(i64::from(limit.min(1000)))
    .fetch_all(&store.pool)
    .await?;
    let head: i64 = rows[0].try_get("head")?;
    let first: Option<i64> = rows[0].try_get("first_sequence")?;
    if after > head {
        return Err(StorageError::InvalidEventCursor);
    }
    let resume_after = first.map_or(head, |first| first - 1);
    if after < resume_after {
        return Err(StorageError::ExpiredEventCursor {
            resume_after: resume_after.unsigned_abs(),
        });
    }
    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        if let Some(sequence) = row.try_get::<Option<i64>, _>("sequence")? {
            let event: InstanceEvent = serde_json::from_value(open_json(row.try_get("record")?)?)?;
            if event.tenant_id != *tenant
                || event.instance_id != id
                || i64::try_from(event.sequence).ok() != Some(sequence)
                || event.schema_version != 1
            {
                return Err(StorageError::Constraint(
                    "instance event scope, sequence, or schema mismatch".into(),
                ));
            }
            events.push(event);
        }
    }
    Ok(events)
}
