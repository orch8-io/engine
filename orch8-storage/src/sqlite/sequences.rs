use orch8_types::error::StorageError;
use orch8_types::ids::*;

use super::helpers::row_to_sequence;
use super::helpers::ts;

/// Insert a sequence row using an already-open connection/transaction. Shared
/// by [`crate::SequenceStore::create_sequence`] (its own transaction) and [`crate::SequenceStore::replace_sequence`] (same transaction as
/// the preceding delete, for atomicity).
pub(super) async fn create_on(
    conn: &mut sqlx::SqliteConnection,
    seq: &orch8_types::sequence::SequenceDefinition,
) -> Result<(), StorageError> {
    let blocks = serde_json::to_string(&seq.blocks)?;
    let interceptors = seq
        .interceptors
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let input_schema = seq
        .input_schema
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let sla = seq.sla.as_ref().map(serde_json::to_string).transpose()?;
    let on_failure = seq
        .on_failure
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let on_cancel = seq
        .on_cancel
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let embed = seq.embed.as_ref().map(serde_json::to_string).transpose()?;
    let placement = seq
        .placement
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    sqlx::query(
        "INSERT INTO sequences (id, tenant_id, namespace, name, version, deprecated, status, blocks, interceptors, input_schema, sla, on_failure, on_cancel, created_at, sub_tenant, embed, placement) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)"
    )
    .bind(seq.id.into_uuid().to_string())
    .bind(seq.tenant_id.as_str())
    .bind(seq.namespace.as_str())
    .bind(&seq.name)
    .bind(seq.version)
    .bind(seq.deprecated as i32)
    .bind(seq.status.to_string())
    .bind(&blocks)
    .bind(&interceptors)
    .bind(&input_schema)
    .bind(&sla)
    .bind(&on_failure)
    .bind(&on_cancel)
    .bind(ts(seq.created_at))
    .bind(seq.sub_tenant.as_deref())
    .bind(&embed)
    .bind(&placement)
    .execute(conn).await?;
    Ok(())
}

pub(super) async fn get_on(
    conn: &mut sqlx::SqliteConnection,
    id: SequenceId,
) -> Result<Option<orch8_types::sequence::SequenceDefinition>, StorageError> {
    let row = sqlx::query("SELECT * FROM sequences WHERE id = ?1")
        .bind(id.to_string())
        .fetch_optional(conn)
        .await?;
    row.map(|r| row_to_sequence(&r)).transpose()
}

/// Delete a sequence row (and its dependent instances/cron schedules) using
/// an already-open connection/transaction. Shared by [`crate::SequenceStore::delete_sequence`] (its own
/// transaction) and [`crate::SequenceStore::replace_sequence`] (same transaction as the following insert,
/// for atomicity).
pub(super) async fn delete_on(
    conn: &mut sqlx::SqliteConnection,
    id: SequenceId,
) -> Result<(), StorageError> {
    let id_str = id.to_string();
    // Also acquire the writer fence when invoked through the borrowed-transaction
    // compatibility entry point, before any report-retention reads.
    sqlx::query("UPDATE sequences SET id=id WHERE id=?1")
        .bind(&id_str)
        .execute(&mut *conn)
        .await?;

    // Refuse while any non-terminal instance still runs this sequence
    // (L3-03): a caller that skipped the API's active-instance check must
    // never cascade live work away. Only terminal instances are removed below.
    let active: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM task_instances \
         WHERE sequence_id = ?1 AND state NOT IN ('completed', 'failed', 'cancelled')",
    )
    .bind(&id_str)
    .fetch_one(&mut *conn)
    .await?;
    if active > 0 {
        return Err(StorageError::Conflict(format!(
            "sequence {id} still has {active} non-terminal instance(s)"
        )));
    }
    let prepared: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM mobile_catalog_run_requests WHERE sequence_id = ?1 AND state = 'prepared')")
        .bind(&id_str).fetch_one(&mut *conn).await?;
    if prepared {
        return Err(StorageError::Conflict(format!(
            "sequence {id} is pinned by prepared scoped run requests"
        )));
    }

    let terminal_pending: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM terminal_intents i JOIN task_instances t ON t.id=i.instance_id AND t.tenant_id=i.tenant_id WHERE t.sequence_id=?1 AND i.status IN ('pending','claimed'))")
        .bind(&id_str).fetch_one(&mut *conn).await?;
    if terminal_pending {
        return Err(StorageError::Conflict(format!(
            "sequence {id} retains pending terminal policies"
        )));
    }
    let retained:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM worker_report_intents r JOIN task_instances t ON t.tenant_id=r.tenant_id WHERE t.sequence_id=?1 AND r.acked=0 AND (r.instance_id=t.id OR r.continuity_id IN(SELECT ce.continuity_id FROM continuity_executions ce WHERE ce.tenant_id=t.tenant_id AND json_extract(ce.record,'$.current_instance_id')=t.id)))").bind(&id_str).fetch_one(&mut *conn).await?;
    if retained {
        return Err(StorageError::Conflict(format!(
            "sequence {id} retains pending worker reports"
        )));
    }
    sqlx::query("INSERT INTO instance_tx_active(instance_id) SELECT id FROM task_instances WHERE sequence_id=?1 ON CONFLICT DO NOTHING")
        .bind(&id_str).execute(&mut *conn).await?;
    // Select dependent IDs inside SQLite instead of expanding one bind per
    // instance. The query stays within the bind limit regardless of run count.
    // (Every remaining instance of the sequence is terminal, per the check.)
    for sql in [
        "DELETE FROM block_outputs WHERE instance_id IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
        "DELETE FROM execution_tree WHERE instance_id IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
        "DELETE FROM signal_inbox WHERE instance_id IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
        "DELETE FROM worker_tasks WHERE instance_id IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
        "DELETE FROM externalized_state WHERE instance_id IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
        "DELETE FROM instance_kv_state WHERE instance_id IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
        "DELETE FROM injected_blocks WHERE instance_id IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
        // No FK/cascade on SQLite for these; same set as
        // `delete_terminal_instances`.
        "DELETE FROM step_logs WHERE instance_id IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
        "DELETE FROM audit_log WHERE instance_id IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
        "DELETE FROM usage_events WHERE instance_id IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
        "DELETE FROM emit_event_dedupe WHERE scope_kind = 'parent' AND scope_value IN (SELECT id FROM task_instances WHERE sequence_id = ?1)",
    ] {
        sqlx::query(sql).bind(&id_str).execute(&mut *conn).await?;
    }

    sqlx::query("DELETE FROM task_instances WHERE sequence_id = ?1")
        .bind(&id_str)
        .execute(&mut *conn)
        .await?;

    sqlx::query("DELETE FROM cron_schedules WHERE sequence_id = ?1")
        .bind(&id_str)
        .execute(&mut *conn)
        .await?;

    sqlx::query("DELETE FROM sequences WHERE id = ?1")
        .bind(&id_str)
        .execute(&mut *conn)
        .await?;

    Ok(())
}
