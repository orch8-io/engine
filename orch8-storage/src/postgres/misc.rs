use chrono::DateTime;
use chrono::Utc;

use orch8_types::error::StorageError;

use orch8_types::worker::WorkerAttemptEventKind;

use super::PostgresStorage;
use super::rows::WorkerTaskRow;

// === Idempotency ===

// === Concurrency ===

// === Recovery ===

// === Sub-Sequences ===

// === Task Queue Routing ===

pub(super) async fn claim_worker_tasks_from_queue(
    store: &PostgresStorage,
    queue_name: &str,
    handler_name: &str,
    worker_id: &str,
    limit: u32,
    request: Option<&crate::worker_claim::WorkerClaimRequest>,
) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
    let mut tx = store.pool.begin().await?;
    let principal = crate::worker_claim::claim_principal(request);
    let result=async {
    if let Some(request) = request
        && !super::worker_version_pins::admits_claim(&mut tx, request).await?
    {
        return Ok(crate::worker_claim::WorkerClaimBatch::version_blocked());
    }

    let rows = sqlx::query_as::<_, WorkerTaskRow>(
        r"
        UPDATE worker_tasks
        SET state = 'claimed', worker_id = $4, claimed_at = NOW(), heartbeat_at = NOW(), claim_epoch = claim_epoch + 1,
            lease_secs = NULL, claimed_runtime_kind = NULL
        WHERE id IN (
            SELECT id FROM worker_tasks
            WHERE handler_name = $1 AND handler_name<>'orch8.delegation' AND NOT EXISTS(SELECT 1 FROM delegation_publications dp WHERE dp.task_id=worker_tasks.id) AND state = 'pending' AND claim_epoch>=0 AND claim_epoch<9223372036854775807 AND (NOT wait_for_callback OR (timeout_ms IS NOT NULL AND EXTRACT(EPOCH FROM created_at) + timeout_ms::numeric / 1000 > EXTRACT(EPOCH FROM clock_timestamp()))) AND NOT awaiting_dispatch
              AND queue_name = $5
              AND NOT EXISTS (SELECT 1 FROM task_instances ti WHERE ti.id=worker_tasks.instance_id AND ti.state IN ('completed','failed','cancelled'))
              AND NOT EXISTS (SELECT 1 FROM delegation_proxy_native_history bad_relay WHERE bad_relay.instance_id=worker_tasks.instance_id) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=worker_tasks.instance_id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=worker_tasks.instance_id AND cut.state IN ('captured','sealed'))
              AND NOT EXISTS (SELECT 1 FROM continuity_executions ce WHERE ce.state='compensating' AND ce.tenant_id=(SELECT ti_owner.tenant_id FROM task_instances ti_owner WHERE ti_owner.id=worker_tasks.instance_id) AND ce.record->>'current_instance_id'=worker_tasks.instance_id::text)
              AND (requirements = '{}'::jsonb OR (requirements - 'prefer' = '{}'::jsonb AND (requirements->'prefer'->>'worker_id' = $4 OR (requirements->'prefer'->>'until_ms')::bigint <= (EXTRACT(EPOCH FROM NOW()) * 1000)::bigint)))
            ORDER BY created_at ASC
            LIMIT $3
            FOR UPDATE SKIP LOCKED
        )
        RETURNING *
        ",
    )
    .bind(handler_name)
    .bind(worker_id)
    .bind(i64::from(limit))
    .bind(worker_id)
    .bind(queue_name)
    .fetch_all(&mut *tx)
    .await?;
    let tasks: Vec<_> = rows
        .into_iter()
        .map(WorkerTaskRow::into_task)
        .collect::<Result<_, _>>()?;
    let events: Vec<_> = tasks
        .iter()
        .map(|task| {
            super::workers::transition_event(
                task.id,
                task.claim_epoch,
                task.worker_id.clone(),
                WorkerAttemptEventKind::Claimed,
                None,
            )
        })
        .collect();
    let transport = super::worker_claim::record_with_context_on(&mut tx, &tasks, principal).await?;
    super::workers::insert_attempt_events(&mut tx, &events).await?;
    crate::worker_claim::WorkerClaimBatch::new(tasks, transport)
    }.await;
    super::finish_transaction(tx, result).await
}

/// Tenant-scoped variant — same lock-and-filter discipline as
/// `super::workers::claim_for_tenant`. See that function's doc for the
/// "claim then filter" anti-pattern this replaces.
pub(super) async fn claim_worker_tasks_from_queue_for_tenant(
    store: &PostgresStorage,
    queue_name: &str,
    handler_name: &str,
    worker_id: &str,
    tenant_id: &orch8_types::TenantId,
    limit: u32,
    request: Option<&crate::worker_claim::WorkerClaimRequest>,
) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
    let mut tx = store.pool.begin().await?;
    let principal = crate::worker_claim::claim_principal(request);
    let result=async {
    if let Some(request) = request
        && !super::worker_version_pins::admits_claim(&mut tx, request).await?
    {
        return Ok(crate::worker_claim::WorkerClaimBatch::version_blocked());
    }

    let rows = sqlx::query_as::<_, WorkerTaskRow>(
        r"
        UPDATE worker_tasks
        SET state = 'claimed', worker_id = $2, claimed_at = NOW(), heartbeat_at = NOW(), claim_epoch = claim_epoch + 1,
            lease_secs = NULL, claimed_runtime_kind = NULL
        WHERE id IN (
            SELECT wt.id FROM worker_tasks wt
            JOIN task_instances ti ON ti.id = wt.instance_id
            WHERE wt.handler_name = $1 AND wt.handler_name<>'orch8.delegation' AND NOT EXISTS(SELECT 1 FROM delegation_publications dp WHERE dp.task_id=wt.id)
              AND wt.state = 'pending' AND wt.claim_epoch>=0 AND wt.claim_epoch<9223372036854775807 AND (NOT wt.wait_for_callback OR (wt.timeout_ms IS NOT NULL AND EXTRACT(EPOCH FROM wt.created_at) + wt.timeout_ms::numeric / 1000 > EXTRACT(EPOCH FROM clock_timestamp())))
              AND NOT wt.awaiting_dispatch
              AND (wt.requirements = '{}'::jsonb OR (wt.requirements - 'prefer' = '{}'::jsonb AND (wt.requirements->'prefer'->>'worker_id' = $2 OR (wt.requirements->'prefer'->>'until_ms')::bigint <= (EXTRACT(EPOCH FROM NOW()) * 1000)::bigint)))
              AND wt.queue_name = $3
              AND ti.tenant_id = $5
              AND ti.state NOT IN ('completed','failed','cancelled')
              AND NOT EXISTS (SELECT 1 FROM delegation_proxy_native_history bad_relay WHERE bad_relay.instance_id=wt.instance_id) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=wt.instance_id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=wt.instance_id AND cut.state IN ('captured','sealed'))
              AND NOT EXISTS (SELECT 1 FROM continuity_executions ce WHERE ce.state='compensating' AND ce.tenant_id=(SELECT ti_owner.tenant_id FROM task_instances ti_owner WHERE ti_owner.id=wt.instance_id) AND ce.record->>'current_instance_id'=wt.instance_id::text)
            ORDER BY wt.created_at ASC
            LIMIT $4
            FOR UPDATE OF wt SKIP LOCKED
        )
        RETURNING *
        ",
    )
    .bind(handler_name)
    .bind(worker_id)
    .bind(queue_name)
    .bind(i64::from(limit))
    .bind(tenant_id.as_str())
    .fetch_all(&mut *tx)
    .await?;
    let tasks: Vec<_> = rows
        .into_iter()
        .map(WorkerTaskRow::into_task)
        .collect::<Result<_, _>>()?;
    let events: Vec<_> = tasks
        .iter()
        .map(|task| {
            super::workers::transition_event(
                task.id,
                task.claim_epoch,
                task.worker_id.clone(),
                WorkerAttemptEventKind::Claimed,
                None,
            )
        })
        .collect();
    let transport = super::worker_claim::record_with_context_on(&mut tx, &tasks, principal).await?;
    super::workers::insert_attempt_events(&mut tx, &events).await?;
    crate::worker_claim::WorkerClaimBatch::new(tasks, transport)
    }.await;
    super::finish_transaction(tx, result).await
}

// === Dynamic Step Injection ===

// === Emit Event Dedupe ===

// === Health ===

// === Auxiliary retention ===

/// See [`crate::ResourceStore::delete_expired_auxiliary`]. Each statement
/// deletes at most `limit` rows (`ctid IN (... LIMIT n)`), so one call never
/// turns into an unbounded DELETE after months without a sweep.
pub(super) async fn delete_expired_auxiliary(
    store: &PostgresStorage,
    retention: &crate::AuxiliaryRetention,
    limit: u32,
) -> Result<u64, StorageError> {
    // (table, predicate on $1 = cutoff). Constants only — never input.
    let sweeps: [(Option<DateTime<Utc>>, &str, &str); 9] = [
        (
            retention.worker_attempt_events_before,
            "worker_task_attempt_events",
            "created_at < $1",
        ),
        (
            retention.settled_events_before,
            "event_inbox",
            "status IN ('consumed', 'expired') AND received_at < $1",
        ),
        (
            retention.sub_tenant_executions_before,
            "sub_tenant_executions",
            "started_at < $1",
        ),
        (
            retention.mobile_errors_before,
            "telemetry_mobile_errors",
            "received_at < $1",
        ),
        (
            retention.mobile_terminal_status_before,
            "mobile_instance_status",
            "state IN ('completed', 'failed', 'cancelled') AND updated_at < $1",
        ),
        (
            retention.mobile_settled_approvals_before,
            "mobile_approval_requests",
            "state <> 'pending' AND created_at < $1",
        ),
        (
            retention.stopped_nodes_before,
            "cluster_nodes",
            "status = 'stopped' AND last_heartbeat_at < $1",
        ),
        (
            retention.worker_registrations_before,
            "worker_registrations",
            "last_seen_at < $1",
        ),
        (
            retention.worker_registrations_before,
            "worker_route_observations",
            "last_seen_at < $1",
        ),
    ];
    let mut max_deleted = 0;
    for (cutoff, table, predicate) in sweeps {
        let Some(cutoff) = cutoff else { continue };
        let sql = format!(
            "DELETE FROM {table} WHERE ctid IN (SELECT ctid FROM {table} WHERE {predicate} LIMIT $2)"
        );
        let deleted = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(cutoff)
            .bind(i64::from(limit))
            .execute(&store.pool)
            .await?
            .rows_affected();
        max_deleted = max_deleted.max(deleted);
    }
    Ok(max_deleted)
}
