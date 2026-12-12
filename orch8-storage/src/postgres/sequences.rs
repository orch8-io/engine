use orch8_types::error::StorageError;
use orch8_types::ids::SequenceId;
use orch8_types::sequence::SequenceDefinition;

use super::rows::SequenceRow;

/// Insert a sequence row using an already-open connection/transaction.
/// Shared by [`crate::SequenceStore::create_sequence`] (its own transaction) and [`crate::SequenceStore::replace_sequence`] (same
/// transaction as the preceding delete, for atomicity).
pub(super) async fn create_on(
    conn: &mut sqlx::PgConnection,
    seq: &SequenceDefinition,
) -> Result<(), StorageError> {
    let definition = serde_json::json!({
        "blocks": seq.blocks,
        "interceptors": seq.interceptors,
        "input_schema": seq.input_schema,
        "sla": seq.sla,
        "on_failure": seq.on_failure,
        "on_cancel": seq.on_cancel,
        "sub_tenant": seq.sub_tenant,
        "embed": seq.embed,
        "placement": seq.placement,
    });
    sqlx::query(
        r"
        INSERT INTO sequences (id, tenant_id, namespace, name, definition, version, deprecated, status, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ",
    )
    .bind(seq.id.into_uuid())
    .bind(seq.tenant_id.as_str())
    .bind(seq.namespace.as_str())
    .bind(&seq.name)
    .bind(&definition)
    .bind(seq.version)
    .bind(seq.deprecated)
    .bind(seq.status.to_string())
    .bind(seq.created_at)
    .execute(conn)
    .await?;
    Ok(())
}

pub(super) async fn get_on(
    conn: &mut sqlx::PgConnection,
    id: SequenceId,
) -> Result<Option<SequenceDefinition>, StorageError> {
    let row = sqlx::query_as::<_, SequenceRow>(
        "SELECT id, tenant_id, namespace, name, definition, version, deprecated, status, created_at FROM sequences WHERE id = $1",
    )
    .bind(id.into_uuid())
    .fetch_optional(&mut *conn)
    .await?;
    row.map(SequenceRow::into_definition).transpose()
}

/// Delete a sequence row (and its dependent instances/cron schedules) using
/// an already-open connection/transaction. Shared by [`crate::SequenceStore::delete_sequence`] (its own
/// transaction) and [`crate::SequenceStore::replace_sequence`] (same transaction as the following insert,
/// for atomicity).
pub(super) async fn delete_on(
    conn: &mut sqlx::PgConnection,
    id: SequenceId,
) -> Result<(), StorageError> {
    // Cascade: remove terminal instances (and their FK dependents) before
    // deleting the sequence. Refuse outright while any non-terminal instance
    // still runs this sequence (L3-03): callers that skipped the API's
    // active-instance check — or raced an instance create past it — must
    // never cascade live work away. The FK from `task_instances.sequence_id`
    // is the backstop for an instance inserted after this check: the final
    // `DELETE FROM sequences` then fails instead of orphaning it.
    let active: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM task_instances \
         WHERE sequence_id = $1 AND state NOT IN ('completed', 'failed', 'cancelled')",
    )
    .bind(id.into_uuid())
    .fetch_one(&mut *conn)
    .await?;
    if active > 0 {
        return Err(StorageError::Conflict(format!(
            "sequence {id} still has {active} non-terminal instance(s)"
        )));
    }

    let retained_ids: Vec<uuid::Uuid> =
        sqlx::query_scalar("SELECT id FROM task_instances WHERE sequence_id=$1")
            .bind(id.into_uuid())
            .fetch_all(&mut *conn)
            .await?;
    let eligible = super::instances::lock_gc_native_candidates(conn, &retained_ids).await?;
    if eligible.len() != retained_ids.len() {
        return Err(StorageError::Conflict(format!(
            "sequence {id} retains pending reports, terminal policies or native recovery evidence"
        )));
    }
    // Gather the (terminal) instance IDs referencing this sequence.
    let instance_ids: Vec<uuid::Uuid> = sqlx::query_scalar(
        "SELECT id FROM task_instances \
         WHERE sequence_id = $1 AND state IN ('completed', 'failed', 'cancelled')",
    )
    .bind(id.into_uuid())
    .fetch_all(&mut *conn)
    .await?;

    if !instance_ids.is_empty() {
        sqlx::query("INSERT INTO instance_tx_active(instance_id) SELECT UNNEST($1::uuid[]) ON CONFLICT DO NOTHING")
            .bind(&instance_ids).execute(&mut *conn).await?;

        // Delete child tables that lack ON DELETE CASCADE.
        for table in &[
            "block_outputs",
            "execution_tree",
            "signal_inbox",
            "worker_tasks",
            "externalized_state",
            "instance_kv_state",
            // No FK to task_instances (unlike audit_log, which cascades), so
            // these would be orphaned -- same set `delete_terminal_instances`
            // cleans explicitly.
            "step_logs",
            "usage_events",
        ] {
            let sql = match *table {
                "block_outputs" => "DELETE FROM block_outputs WHERE instance_id = ANY($1)",
                "execution_tree" => "DELETE FROM execution_tree WHERE instance_id = ANY($1)",
                "signal_inbox" => "DELETE FROM signal_inbox WHERE instance_id = ANY($1)",
                "worker_tasks" => "DELETE FROM worker_tasks WHERE instance_id = ANY($1)",
                "externalized_state" => {
                    "DELETE FROM externalized_state WHERE instance_id = ANY($1)"
                }
                "instance_kv_state" => "DELETE FROM instance_kv_state WHERE instance_id = ANY($1)",
                "step_logs" => "DELETE FROM step_logs WHERE instance_id = ANY($1)",
                "usage_events" => "DELETE FROM usage_events WHERE instance_id = ANY($1)",
                _ => continue,
            };
            sqlx::query(sql)
                .bind(&instance_ids)
                .execute(&mut *conn)
                .await?;
        }

        // Dedupe rows scoped to a deleted parent can never match again.
        sqlx::query(
            "DELETE FROM emit_event_dedupe \
             WHERE scope_kind = 'parent' AND scope_value = ANY($1::uuid[]::text[])",
        )
        .bind(&instance_ids)
        .execute(&mut *conn)
        .await?;

        sqlx::query("DELETE FROM task_instances WHERE id = ANY($1)")
            .bind(&instance_ids)
            .execute(&mut *conn)
            .await?;
    }

    // Also remove cron schedules referencing this sequence.
    sqlx::query("DELETE FROM cron_schedules WHERE sequence_id = $1")
        .bind(id.into_uuid())
        .execute(&mut *conn)
        .await?;

    sqlx::query("DELETE FROM sequences WHERE id = $1")
        .bind(id.into_uuid())
        .execute(&mut *conn)
        .await?;

    Ok(())
}
