use chrono::DateTime;
use chrono::Utc;

use orch8_types::error::StorageError;
use orch8_types::ids::*;

use orch8_types::worker::WorkerAttemptEventKind;
use orch8_types::worker::WorkerTask;

use super::SqliteStorage;
use super::helpers::row_to_worker_task;
use super::helpers::ts;

// === Idempotency ===

// === Concurrency ===

// === Recovery ===

// === Sub-Sequences ===

// === Task Queue Routing ===

pub(super) async fn claim_worker_tasks_from_queue(
    storage: &SqliteStorage,
    queue_name: &str,
    handler_name: &str,
    worker_id: &str,
    limit: u32,
    request: Option<&crate::worker_claim::WorkerClaimRequest>,
) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
    // `BEGIN IMMEDIATE` (not sqlx's default DEFERRED) — the SELECT and UPDATE
    // form a read-then-write claim; under DEFERRED two concurrent pollers can
    // both SELECT the same pending rows before either UPDATE runs and claim
    // the same task twice. Same convention as `workers::claim`.
    let mut conn = super::helpers::begin_immediate(&storage.pool).await?;
    let result = claim_from_queue_inner(
        &mut conn,
        queue_name,
        handler_name,
        worker_id,
        None,
        limit,
        request,
    )
    .await;
    super::finish_transaction(conn, result).await
}

/// Shared SELECT + UPDATE claim body for the queue-routing claims. When
/// `tenant_id` is `Some`, the SELECT joins `task_instances` to scope the
/// claim to that tenant.
async fn claim_from_queue_inner(
    conn: &mut sqlx::SqliteConnection,
    queue_name: &str,
    handler_name: &str,
    worker_id: &str,
    tenant_id: Option<&TenantId>,
    limit: u32,
    request: Option<&crate::worker_claim::WorkerClaimRequest>,
) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
    if let Some(request) = request
        && !super::worker_version_pins::admits_claim(conn, request).await?
    {
        return Ok(crate::worker_claim::WorkerClaimBatch::version_blocked());
    }
    let rows = if let Some(tenant) = tenant_id {
        sqlx::query(
            "SELECT wt.* FROM worker_tasks wt
             JOIN task_instances ti ON ti.id = wt.instance_id
             WHERE wt.queue_name=?1 AND wt.handler_name=?2 AND wt.handler_name<>'orch8.delegation' AND NOT EXISTS(SELECT 1 FROM delegation_publications dp WHERE dp.task_id=wt.id) AND wt.state='pending' AND wt.claim_epoch>=0 AND wt.claim_epoch<9223372036854775807 AND (NOT wt.wait_for_callback OR (wt.timeout_ms IS NOT NULL AND julianday(wt.created_at) + wt.timeout_ms / 86400000.0 > julianday('now')))
               AND wt.awaiting_dispatch=0 AND (wt.requirements='{}' OR (json_remove(wt.requirements,'$.prefer')='{}' AND (json_extract(wt.requirements,'$.prefer.worker_id')=?5 OR json_extract(wt.requirements,'$.prefer.until_ms') <= CAST((julianday('now') - 2440587.5) * 86400000.0 AS INTEGER))))
               AND ti.tenant_id=?4
               AND ti.state NOT IN ('completed','failed','cancelled') AND NOT EXISTS (SELECT 1 FROM delegation_proxy_native_history bad_relay WHERE bad_relay.instance_id=wt.instance_id) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=wt.instance_id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=wt.instance_id AND cut.state IN ('captured','sealed'))
               AND NOT EXISTS (SELECT 1 FROM continuity_executions ce WHERE ce.state='compensating' AND ce.tenant_id=(SELECT ti_owner.tenant_id FROM task_instances ti_owner WHERE ti_owner.id=wt.instance_id) AND json_extract(ce.record,'$.current_instance_id')=wt.instance_id)
             ORDER BY wt.created_at ASC
             LIMIT ?3",
        )
        .bind(queue_name)
        .bind(handler_name)
        .bind(limit as i64)
        .bind(tenant.as_str())
        .bind(worker_id)
        .fetch_all(&mut *conn)
        .await?
    } else {
        sqlx::query("SELECT * FROM worker_tasks WHERE queue_name=?1 AND handler_name=?2 AND handler_name<>'orch8.delegation' AND NOT EXISTS(SELECT 1 FROM delegation_publications dp WHERE dp.task_id=worker_tasks.id) AND state='pending' AND claim_epoch>=0 AND claim_epoch<9223372036854775807 AND (NOT wait_for_callback OR (timeout_ms IS NOT NULL AND julianday(created_at) + timeout_ms / 86400000.0 > julianday('now'))) AND awaiting_dispatch=0 AND (requirements='{}' OR (json_remove(requirements,'$.prefer')='{}' AND (json_extract(requirements,'$.prefer.worker_id')=?4 OR json_extract(requirements,'$.prefer.until_ms') <= CAST((julianday('now') - 2440587.5) * 86400000.0 AS INTEGER)))) AND NOT EXISTS (SELECT 1 FROM task_instances ti WHERE ti.id=worker_tasks.instance_id AND ti.state IN ('completed','failed','cancelled')) AND NOT EXISTS (SELECT 1 FROM delegation_proxy_native_history bad_relay WHERE bad_relay.instance_id=worker_tasks.instance_id) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=worker_tasks.instance_id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=worker_tasks.instance_id AND cut.state IN ('captured','sealed')) AND NOT EXISTS (SELECT 1 FROM continuity_executions ce WHERE ce.state='compensating' AND ce.tenant_id=(SELECT ti_owner.tenant_id FROM task_instances ti_owner WHERE ti_owner.id=worker_tasks.instance_id) AND json_extract(ce.record,'$.current_instance_id')=worker_tasks.instance_id) ORDER BY created_at ASC LIMIT ?3")
            .bind(queue_name)
            .bind(handler_name)
            .bind(limit as i64)
            .bind(worker_id)
            .fetch_all(&mut *conn)
            .await?
    };
    let mut tasks: Vec<WorkerTask> = rows
        .iter()
        .map(row_to_worker_task)
        .collect::<Result<Vec<_>, _>>()?;
    let now_dt = chrono::Utc::now();
    let now = ts(now_dt);
    for t in &mut tasks {
        t.state = orch8_types::worker::WorkerTaskState::Claimed;
        t.worker_id = Some(worker_id.to_string());
        t.claimed_at = Some(now_dt);
        t.heartbeat_at = Some(now_dt);
        t.claim_epoch = crate::worker_claim::next_epoch(t.claim_epoch)?;
        t.lease_secs = None;
        t.claimed_runtime_kind = None;
    }
    let mut transport = crate::worker_claim::IssuedTransport::default();
    if !tasks.is_empty() {
        let mut qb = sqlx::QueryBuilder::new("UPDATE worker_tasks SET state='claimed', worker_id=");
        qb.push_bind(worker_id);
        qb.push(", claimed_at=");
        qb.push_bind(&now);
        qb.push(", heartbeat_at=");
        qb.push_bind(&now);
        qb.push(", claim_epoch=claim_epoch+1, lease_secs=NULL, claimed_runtime_kind=NULL");
        qb.push(" WHERE id IN (");
        let mut separated = qb.separated(",");
        for t in &tasks {
            separated.push_bind(t.id.to_string());
        }
        separated.push_unseparated(")");
        qb.build().execute(&mut *conn).await?;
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
        transport = super::worker_claim::record_with_context_on(
            conn,
            &tasks,
            crate::worker_claim::claim_principal(request),
        )
        .await?;
        super::workers::insert_attempt_events(conn, &events).await?;
    }
    crate::worker_claim::WorkerClaimBatch::new(tasks, transport)
}

/// Tenant-scoped variant — SELECT and UPDATE share a single transaction so
/// the tenant predicate and claim happen atomically. See
/// `postgres::workers::claim_for_tenant` for the anti-pattern this
/// replaces.
pub(super) async fn claim_worker_tasks_from_queue_for_tenant(
    storage: &SqliteStorage,
    queue_name: &str,
    handler_name: &str,
    worker_id: &str,
    tenant_id: &TenantId,
    limit: u32,
    request: Option<&crate::worker_claim::WorkerClaimRequest>,
) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
    // BEGIN IMMEDIATE for the same double-claim reason as
    // `claim_worker_tasks_from_queue` above.
    let mut conn = super::helpers::begin_immediate(&storage.pool).await?;
    let result = claim_from_queue_inner(
        &mut conn,
        queue_name,
        handler_name,
        worker_id,
        Some(tenant_id),
        limit,
        request,
    )
    .await;
    super::finish_transaction(conn, result).await
}

// === Emit Event Dedupe ===

// === Health ===

// === Auxiliary retention ===

/// See [`crate::ResourceStore::delete_expired_auxiliary`]. Each statement
/// deletes at most `limit` rows and commits on its own, so the writer lock is
/// never held across the whole sweep.
pub(super) async fn delete_expired_auxiliary(
    storage: &SqliteStorage,
    retention: &crate::AuxiliaryRetention,
    limit: u32,
) -> Result<u64, StorageError> {
    // (table, predicate on ?1 = cutoff). Constants only — never input.
    // SQLite has no `telemetry_mobile_errors` table (server-only telemetry),
    // so `mobile_errors_before` is a no-op here.
    let sweeps: [(Option<DateTime<Utc>>, &str, &str); 8] = [
        (
            retention.worker_attempt_events_before,
            "worker_task_attempt_events",
            "created_at < ?1",
        ),
        (
            retention.settled_events_before,
            "event_inbox",
            "status IN ('consumed', 'expired') AND received_at < ?1",
        ),
        (
            retention.sub_tenant_executions_before,
            "sub_tenant_executions",
            "started_at < ?1",
        ),
        (
            retention.mobile_terminal_status_before,
            "mobile_instance_status",
            "state IN ('completed', 'failed', 'cancelled') AND updated_at < ?1",
        ),
        (
            retention.mobile_settled_approvals_before,
            "mobile_approval_requests",
            "state <> 'pending' AND created_at < ?1",
        ),
        (
            retention.stopped_nodes_before,
            "cluster_nodes",
            "status = 'stopped' AND last_heartbeat_at < ?1",
        ),
        (
            retention.worker_registrations_before,
            "worker_registrations",
            "last_seen_at < ?1",
        ),
        (
            retention.worker_registrations_before,
            "worker_route_observations",
            "last_seen_at < ?1",
        ),
    ];
    let mut max_deleted = 0;
    for (cutoff, table, predicate) in sweeps {
        let Some(cutoff) = cutoff else { continue };
        let sql = format!(
            "DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} WHERE {predicate} LIMIT ?2)"
        );
        let deleted = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(ts(cutoff))
            .bind(i64::from(limit))
            .execute(&storage.pool)
            .await?
            .rows_affected();
        max_deleted = max_deleted.max(deleted);
    }
    Ok(max_deleted)
}
