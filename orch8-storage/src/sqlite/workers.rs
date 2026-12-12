use chrono::Utc;
use sqlx::{AssertSqlSafe, Row as _};
use std::collections::HashMap;
use std::time::Duration;
use tracing::instrument;
use uuid::Uuid;

use orch8_types::error::StorageError;
use orch8_types::worker::{
    WorkerAttemptEventKind, WorkerClaim, WorkerTask, WorkerTaskAttemptEvent,
};

use super::SqliteStorage;
use super::helpers::{begin_immediate, row_to_worker_task, ts};

// A workflow deadline is part of mutation authority even before the reaper runs.
macro_rules! workflow_deadline_live {
    () => {
        "((heartbeat_timeout_secs IS NULL OR (COALESCE(julianday(COALESCE(heartbeat_at, claimed_at)) + heartbeat_timeout_secs / 86400.0 > julianday('now'), FALSE) AND (timeout_ms IS NULL OR julianday(created_at) + timeout_ms / 86400000.0 > julianday('now')))) AND (NOT wait_for_callback OR (timeout_ms IS NOT NULL AND julianday(created_at) + timeout_ms / 86400000.0 > julianday('now'))))"
    };
}

/// INSERT for one worker task. On an `(instance_id, block_id)` conflict with
/// a still-pending row of the same attempt (a retry pre-inserted by a
/// failure/lease resolution) the dispatch-time effect id, ownership epoch,
/// and credential flag are filled in. Mirrors the Postgres upsert, including
/// `awaiting_dispatch`: a retry row stays unclaimable until the re-dispatch
/// binds its effect id in this same statement.
pub(super) async fn insert_task(
    conn: &mut sqlx::SqliteConnection,
    t: &WorkerTask,
    awaiting_dispatch: bool,
) -> Result<Option<String>, StorageError> {
    let scoped: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM mobile_remote_run_materializations WHERE instance_id=?1) OR EXISTS(SELECT 1 FROM mobile_remote_run_bindings WHERE local_run_id=?1) OR EXISTS(SELECT 1 FROM mobile_catalog_run_requests WHERE id=?1) OR EXISTS(SELECT 1 FROM task_instances i JOIN mobile_accounts a ON i.tenant_id='mobile-account-' || a.id WHERE i.id=?1)"
    ).bind(t.instance_id.to_string()).fetch_one(&mut *conn).await?;
    if scoped {
        return Err(StorageError::Unsupported(
            "catalog worker dispatch needs scoped worker provenance".into(),
        ));
    }
    let inserted = sqlx::query(
        "INSERT INTO worker_tasks (id,instance_id,block_id,handler_name,params,context,state,worker_id,queue_name,requirements,output,error_message,error_retryable,attempt,timeout_ms,claimed_at,heartbeat_at,claim_epoch,resume_checkpoint,checkpoint_seq,completed_at,created_at,effect_id,continuity_epoch,lease_secs,carries_credentials,claimed_runtime_kind,awaiting_dispatch,tenant_id,heartbeat_timeout_secs,wait_for_callback) \
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,(SELECT tenant_id FROM task_instances WHERE id = ?2),?29,?30) \
         ON CONFLICT(instance_id,block_id) DO UPDATE SET \
             effect_id = COALESCE(worker_tasks.effect_id, excluded.effect_id), \
             continuity_epoch = COALESCE(worker_tasks.continuity_epoch, excluded.continuity_epoch), \
             carries_credentials = MAX(worker_tasks.carries_credentials, excluded.carries_credentials), \
             awaiting_dispatch = excluded.awaiting_dispatch \
         WHERE worker_tasks.state = 'pending' AND worker_tasks.attempt = excluded.attempt RETURNING id"
    )
    .bind(t.id.to_string())
    .bind(t.instance_id.into_uuid().to_string())
    .bind(t.block_id.as_str())
    .bind(&t.handler_name)
    .bind(serde_json::to_string(&t.params)?)
    .bind(serde_json::to_string(&t.context)?)
    .bind(t.state.to_string())
    .bind(&t.worker_id)
    .bind(&t.queue_name)
    .bind(serde_json::to_string(&t.requirements)?)
    .bind(t.output.as_ref().map(serde_json::to_string).transpose()?)
    .bind(&t.error_message)
    .bind(t.error_retryable.map(|b| b as i32))
    .bind(i64::from(t.attempt))
    .bind(t.timeout_ms)
    .bind(t.claimed_at.map(ts))
    .bind(t.heartbeat_at.map(ts))
    .bind(crate::worker_claim::sql_counter(t.claim_epoch)?)
    .bind(
        t.resume_checkpoint
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?,
    )
    .bind(crate::worker_claim::sql_counter(t.checkpoint_seq)?)
    .bind(t.completed_at.map(ts))
    .bind(ts(t.created_at))
    .bind(t.effect_id.map(|id| id.to_string()))
    .bind(t.continuity_epoch.map(crate::worker_claim::sql_counter).transpose()?)
    .bind(t.lease_secs.map(i64::from))
    .bind(i64::from(t.carries_credentials))
    .bind(t.claimed_runtime_kind.map(orch8_types::continuity::RuntimeKind::as_str))
    .bind(i64::from(awaiting_dispatch))
    .bind(t.heartbeat_timeout_secs.map(i64::from))
    .bind(t.wait_for_callback)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(inserted.map(|row| row.get::<String, _>("id")))
}

#[instrument(skip(storage, t), fields(task_id = %t.id, handler = %t.handler_name))]
pub(super) async fn create(storage: &SqliteStorage, t: &WorkerTask) -> Result<(), StorageError> {
    let mut tx = begin_immediate(&storage.pool).await?;
    let result = async {
        if let Some(id) = insert_task(&mut tx, t, false).await? {
            super::worker_invocations::capture(&mut tx, &id, None).await?;
        }
        Ok(())
    }
    .await;
    super::finish_transaction(tx, result).await
}

pub(super) fn transition_event(
    task_id: Uuid,
    claim_epoch: u64,
    worker_id: Option<String>,
    event: WorkerAttemptEventKind,
    reason: Option<String>,
) -> WorkerTaskAttemptEvent {
    WorkerTaskAttemptEvent {
        id: Uuid::now_v7(),
        task_id,
        claim_epoch,
        worker_id,
        event,
        reason,
        created_at: Utc::now(),
    }
}

pub(super) async fn insert_attempt_events(
    conn: &mut sqlx::SqliteConnection,
    events: &[WorkerTaskAttemptEvent],
) -> Result<(), StorageError> {
    if events.is_empty() {
        return Ok(());
    }
    let mut qb = sqlx::QueryBuilder::new(
        "INSERT INTO worker_task_attempt_events (id,task_id,claim_epoch,worker_id,event,reason,created_at) ",
    );
    let epochs = events
        .iter()
        .map(|event| crate::worker_claim::sql_counter(event.claim_epoch))
        .collect::<Result<Vec<_>, _>>()?;
    qb.push_values(events.iter().zip(epochs), |mut row, (event, epoch)| {
        row.push_bind(event.id.to_string())
            .push_bind(event.task_id.to_string())
            .push_bind(epoch)
            .push_bind(&event.worker_id)
            .push_bind(event.event.as_str())
            .push_bind(&event.reason)
            .push_bind(ts(event.created_at));
    });
    qb.build().execute(conn).await?;
    Ok(())
}

pub(super) async fn get(
    storage: &SqliteStorage,
    task_id: Uuid,
) -> Result<Option<WorkerTask>, StorageError> {
    let row = sqlx::query("SELECT * FROM worker_tasks WHERE id=?1")
        .bind(task_id.to_string())
        .fetch_optional(&storage.pool)
        .await?;
    row.as_ref().map(row_to_worker_task).transpose()
}

#[instrument(skip(storage, request), fields(handler_name, worker_id, limit))]
pub(super) async fn claim(
    storage: &SqliteStorage,
    handler_name: &str,
    worker_id: &str,
    limit: u32,
    request: Option<&crate::worker_claim::WorkerClaimRequest>,
) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
    // Use `BEGIN IMMEDIATE` rather than sqlx's default `BEGIN` (DEFERRED) so
    // SQLite acquires a RESERVED write lock up-front — the closest equivalent
    // to Postgres's `SELECT ... FOR UPDATE SKIP LOCKED`. Without this, two
    // concurrent workers could both SELECT the same pending rows before
    // either UPDATE, racing on the claim. With IMMEDIATE, one writer wins
    // the lock, the other either waits on `busy_timeout` or fails with
    // `SQLITE_BUSY`.
    //
    // Keep transaction ownership in SQLx so errors and cancelled futures
    // roll back before the connection is reused.
    let mut conn = begin_immediate(&storage.pool).await?;
    let principal = crate::worker_claim::claim_principal(request);
    let result=async {
    if let Some(request) = request
        && !super::worker_version_pins::admits_claim(&mut conn, request).await?
    {
        return Ok(crate::worker_claim::WorkerClaimBatch::version_blocked());
    }


    let select_res = sqlx::query(
        "SELECT * FROM worker_tasks WHERE handler_name=?1 AND handler_name<>'orch8.delegation' AND NOT EXISTS(SELECT 1 FROM delegation_publications dp WHERE dp.task_id=worker_tasks.id) AND state='pending' AND claim_epoch>=0 AND claim_epoch<9223372036854775807 AND (NOT wait_for_callback OR (timeout_ms IS NOT NULL AND julianday(created_at) + timeout_ms / 86400000.0 > julianday('now'))) AND awaiting_dispatch=0 AND (requirements='{}' OR (json_remove(requirements,'$.prefer')='{}' AND (json_extract(requirements,'$.prefer.worker_id')=?3 OR json_extract(requirements,'$.prefer.until_ms') <= CAST((julianday('now') - 2440587.5) * 86400000.0 AS INTEGER)))) \
         AND NOT EXISTS (SELECT 1 FROM task_instances tix WHERE tix.id = worker_tasks.instance_id AND tix.state IN ('completed', 'failed', 'cancelled')) AND NOT EXISTS (SELECT 1 FROM delegation_proxy_native_history bad_relay WHERE bad_relay.instance_id=worker_tasks.instance_id) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=worker_tasks.instance_id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=worker_tasks.instance_id AND cut.state IN ('captured','sealed')) AND NOT EXISTS (SELECT 1 FROM continuity_executions ce WHERE ce.state='compensating' AND ce.tenant_id=(SELECT ti_owner.tenant_id FROM task_instances ti_owner WHERE ti_owner.id=worker_tasks.instance_id) AND json_extract(ce.record,'$.current_instance_id')=worker_tasks.instance_id) \
         ORDER BY created_at ASC LIMIT ?2",
    )
    .bind(handler_name)
    .bind(limit as i64)
    .bind(worker_id)
    .fetch_all(&mut *conn)
    .await;

    let rows = select_res?;

    let mut tasks: Vec<WorkerTask> = rows
        .iter()
        .map(row_to_worker_task)
        .collect::<Result<_, _>>()?;

    let mut transport = crate::worker_claim::IssuedTransport::default();
    if !tasks.is_empty() {
        // Reflect the state change in the returned objects so callers don't
        // see stale 'pending' values after a successful claim.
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
                transition_event(
                    task.id,
                    task.claim_epoch,
                    task.worker_id.clone(),
                    WorkerAttemptEventKind::Claimed,
                    None,
                )
            })
            .collect();
        transport = super::worker_claim::record_with_context_on(&mut conn, &tasks, principal).await?;
    insert_attempt_events(&mut conn, &events).await?;
    }

    crate::worker_claim::WorkerClaimBatch::new(tasks, transport)
    }.await;
    super::finish_transaction(conn, result).await
}

/// Tenant-scoped variant of [`claim`]. The tenant predicate is evaluated
/// inside the same BEGIN IMMEDIATE window as the UPDATE so a claim can
/// never mark a foreign tenant's row claimed (then be invisible to that
/// tenant until reap). Matches `postgres::workers::claim_for_tenant`.
#[instrument(skip(storage, request), fields(handler_name, worker_id, tenant_id = %tenant_id, limit))]
pub(super) async fn claim_for_tenant(
    storage: &SqliteStorage,
    handler_name: &str,
    worker_id: &str,
    tenant_id: &orch8_types::TenantId,
    limit: u32,
    request: Option<&crate::worker_claim::WorkerClaimRequest>,
) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
    let mut conn = begin_immediate(&storage.pool).await?;
    let principal = crate::worker_claim::claim_principal(request);
    let result=async {
    if let Some(request) = request
        && !super::worker_version_pins::admits_claim(&mut conn, request).await?
    {
        return Ok(crate::worker_claim::WorkerClaimBatch::version_blocked());
    }


    let select_res = sqlx::query(
        "SELECT wt.* FROM worker_tasks wt
         JOIN task_instances ti ON ti.id = wt.instance_id
         WHERE wt.handler_name=?1 AND wt.handler_name<>'orch8.delegation' AND NOT EXISTS(SELECT 1 FROM delegation_publications dp WHERE dp.task_id=wt.id) AND wt.state='pending' AND wt.claim_epoch>=0 AND wt.claim_epoch<9223372036854775807 AND (NOT wt.wait_for_callback OR (wt.timeout_ms IS NOT NULL AND julianday(wt.created_at) + wt.timeout_ms / 86400000.0 > julianday('now'))) AND wt.awaiting_dispatch=0 AND (wt.requirements='{}' OR (json_remove(wt.requirements,'$.prefer')='{}' AND (json_extract(wt.requirements,'$.prefer.worker_id')=?4 OR json_extract(wt.requirements,'$.prefer.until_ms') <= CAST((julianday('now') - 2440587.5) * 86400000.0 AS INTEGER)))) AND ti.tenant_id=?3
           AND ti.state NOT IN ('completed', 'failed', 'cancelled') AND NOT EXISTS (SELECT 1 FROM delegation_proxy_native_history bad_relay WHERE bad_relay.instance_id=wt.instance_id) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=wt.instance_id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=wt.instance_id AND cut.state IN ('captured','sealed')) AND NOT EXISTS (SELECT 1 FROM continuity_executions ce WHERE ce.state='compensating' AND ce.tenant_id=(SELECT ti_owner.tenant_id FROM task_instances ti_owner WHERE ti_owner.id=wt.instance_id) AND json_extract(ce.record,'$.current_instance_id')=wt.instance_id)
         ORDER BY wt.created_at ASC
         LIMIT ?2",
    )
    .bind(handler_name)
    .bind(limit as i64)
    .bind(tenant_id.as_str())
    .bind(worker_id)
    .fetch_all(&mut *conn)
    .await;

    let rows = select_res?;

    let mut tasks: Vec<WorkerTask> = rows
        .iter()
        .map(row_to_worker_task)
        .collect::<Result<_, _>>()?;

    let mut transport = crate::worker_claim::IssuedTransport::default();
    if !tasks.is_empty() {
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
                transition_event(
                    task.id,
                    task.claim_epoch,
                    task.worker_id.clone(),
                    WorkerAttemptEventKind::Claimed,
                    None,
                )
            })
            .collect();
        transport = super::worker_claim::record_with_context_on(&mut conn, &tasks, principal).await?;
    insert_attempt_events(&mut conn, &events).await?;
    }

    crate::worker_claim::WorkerClaimBatch::new(tasks, transport)
    }.await;
    super::finish_transaction(conn, result).await
}

/// Upper bound on pending rows one `claim_matching` poll inspects.
const CLAIM_MATCHING_MAX_SCAN: usize = 4096;

#[allow(clippy::too_many_lines)] // Keep the bounded scan, requirements, and lease transaction together.
pub(super) async fn claim_matching(
    storage: &SqliteStorage,
    handler_name: &str,
    worker_id: &str,
    tenant_id: Option<&orch8_types::TenantId>,
    queue_name: Option<&str>,
    runtime: crate::worker_claim::ClaimRuntime<'_>,
    limit: u32,
) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
    let crate::worker_claim::ClaimRuntime {
        capabilities,
        request,
    } = runtime;
    let principal = crate::worker_claim::claim_principal(request);
    // An unqualified session poll grants the default queue only. Named queues
    // require the transport's explicit allowlist check and named-queue selector.
    let default_queue_only = queue_name.is_none()
        && matches!(
            principal,
            Some(crate::worker_claim::WorkerClaimPrincipal::Runtime { .. })
        );
    if limit == 0 {
        return Ok(crate::worker_claim::WorkerClaimBatch::empty());
    }
    let mut conn = begin_immediate(&storage.pool).await?;
    let result=async {
    if let Some(request) = request
        && !super::worker_version_pins::admits_claim(&mut conn, request).await?
    {
        return Ok(crate::worker_claim::WorkerClaimBatch::version_blocked());
    }


    let now = Utc::now();
    let mut tasks = Vec::with_capacity(limit as usize);
    let mut cursor: Option<(String, String)> = None;
    // Cap the scan (rows rejected on capability requirements are skipped in
    // Rust) so a deep backlog of unsatisfiable tasks can't turn one poll into
    // a full-table walk while holding the write lock. Matches Postgres.
    let mut scanned = 0usize;
    while tasks.len() < limit as usize && scanned < CLAIM_MATCHING_MAX_SCAN {
        let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new("SELECT wt.* FROM worker_tasks wt");
        if tenant_id.is_some() {
            query.push(" JOIN task_instances ti ON ti.id=wt.instance_id");
        }
        query
            .push(" WHERE wt.handler_name=")
            .push_bind(handler_name);
        // Retry rows wait for their re-dispatch to bind the effect id.
        query.push(" AND wt.state='pending' AND wt.claim_epoch>=0 AND wt.claim_epoch<9223372036854775807 AND (NOT wt.wait_for_callback OR (wt.timeout_ms IS NOT NULL AND julianday(wt.created_at) + wt.timeout_ms / 86400000.0 > julianday('now'))) AND wt.awaiting_dispatch=0");
        // See the Postgres twin: no work for terminal/cancelled instances.
        query.push(" AND NOT EXISTS (SELECT 1 FROM task_instances tix WHERE tix.id = wt.instance_id AND tix.state IN ('completed', 'failed', 'cancelled')) AND NOT EXISTS (SELECT 1 FROM delegation_proxy_native_history bad_relay WHERE bad_relay.instance_id=wt.instance_id) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=wt.instance_id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=wt.instance_id AND cut.state IN ('captured','sealed')) AND NOT EXISTS (SELECT 1 FROM continuity_executions ce WHERE ce.state='compensating' AND ce.tenant_id=(SELECT ti_owner.tenant_id FROM task_instances ti_owner WHERE ti_owner.id=wt.instance_id) AND json_extract(ce.record,'$.current_instance_id')=wt.instance_id)");
        // Same SQL pushdown as the Postgres twin (strict supersets of
        // `claim_allowed`; the Rust check stays authoritative) so rows this
        // claimant can never take do not fill the scan window.
        query
            .push(" AND (json_extract(wt.requirements,'$.runtime_kinds') IS NULL OR EXISTS (SELECT 1 FROM json_each(wt.requirements,'$.runtime_kinds') k WHERE k.value=")
            .push_bind(capabilities.kind.as_str())
            .push("))");
        query
            .push(" AND (json_extract(wt.requirements,'$.runtime_id') IS NULL OR json_extract(wt.requirements,'$.runtime_id')=")
            .push_bind(capabilities.runtime_id.to_string())
            .push(")");
        // Every required label must be advertised with exactly that value.
        query
            .push(" AND NOT EXISTS (SELECT 1 FROM json_each(wt.requirements,'$.labels') r WHERE NOT EXISTS (SELECT 1 FROM json_each(")
            .push_bind(
                serde_json::to_string(&capabilities.labels).map_err(StorageError::Serialization)?,
            )
            .push(") a WHERE a.key=r.key AND a.value=r.value))");
        query
            .push(" AND (json_extract(wt.requirements,'$.residency') IS NULL OR json_extract(wt.requirements,'$.residency')=")
            .push_bind(
                capabilities
                    .labels
                    .get(orch8_types::placement::RESIDENCY_LABEL)
                    .cloned(),
            )
            .push(")");
        if let Some(queue) = queue_name {
            query.push(" AND wt.queue_name=").push_bind(queue);
        } else if default_queue_only {
            query.push(" AND wt.queue_name IS NULL");
        }
        if let Some(tenant) = tenant_id {
            query.push(" AND ti.tenant_id=").push_bind(tenant.as_str());
        }
        if let Some((created_at, id)) = cursor.as_ref() {
            query
                .push(" AND (wt.created_at > ")
                .push_bind(created_at)
                .push(" OR (wt.created_at = ")
                .push_bind(created_at)
                .push(" AND wt.id > ")
                .push_bind(id)
                .push("))");
        }
        super::delegation_claims::append(&mut query, "wt", capabilities);
        query.push(" ORDER BY wt.created_at, wt.id LIMIT 256");
        let rows = query.build().fetch_all(&mut *conn).await?;
        if rows.is_empty() {
            break;
        }
        scanned += rows.len();
        let page = rows
            .iter()
            .map(row_to_worker_task)
            .collect::<Result<Vec<_>, _>>()?;
        cursor = page
            .last()
            .map(|task| (ts(task.created_at), task.id.to_string()));
        tasks.extend(
            page.into_iter()
                .filter(|task| task.claimable_by(capabilities, now))
                .take(limit as usize - tasks.len()),
        );
    }
    let mut transport = crate::worker_claim::IssuedTransport::default();
    if !tasks.is_empty() {
        let now_dt = Utc::now();
        let now_text = ts(now_dt);
        for task in &mut tasks {
            task.state = orch8_types::worker::WorkerTaskState::Claimed;
            task.worker_id = Some(worker_id.to_string());
            task.claimed_at = Some(now_dt);
            task.heartbeat_at = Some(now_dt);
            task.claim_epoch = crate::worker_claim::next_epoch(task.claim_epoch)?;
            task.lease_secs = capabilities.kind.default_lease_secs();
            task.claimed_runtime_kind = Some(capabilities.kind);
        }
        let mut update = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "UPDATE worker_tasks SET state='claimed', worker_id=",
        );
        update
            .push_bind(worker_id)
            .push(", claimed_at=")
            .push_bind(&now_text)
            .push(", heartbeat_at=")
            .push_bind(&now_text)
            .push(", lease_secs=")
            .push_bind(capabilities.kind.default_lease_secs().map(i64::from))
            .push(", claimed_runtime_kind=")
            .push_bind(capabilities.kind.as_str())
            .push(", claim_epoch=claim_epoch+1 WHERE id IN (");
        let mut ids = update.separated(",");
        for task in &tasks {
            ids.push_bind(task.id.to_string());
        }
        ids.push_unseparated(")");
        super::delegation_claims::append(&mut update, "worker_tasks", capabilities);
        update.push(" AND julianday(").push_bind(ts(capabilities.expires_at)).push(") > julianday('now') RETURNING *");
        let changed = update.build().fetch_all(&mut *conn).await?;
        let mut actual = changed.iter().map(row_to_worker_task).collect::<Result<Vec<_>, _>>()?
            .into_iter().map(|task| (task.id, task)).collect::<HashMap<_, _>>();
        tasks = tasks.into_iter().filter_map(|task| actual.remove(&task.id)).collect();
        let events = tasks
            .iter()
            .map(|task| {
                transition_event(
                    task.id,
                    task.claim_epoch,
                    task.worker_id.clone(),
                    WorkerAttemptEventKind::Claimed,
                    None,
                )
            })
            .collect::<Vec<_>>();
        transport = super::worker_claim::record_with_context_on(&mut conn, &tasks, principal).await?;
    insert_attempt_events(&mut conn, &events).await?;
    }
    crate::worker_claim::WorkerClaimBatch::new(tasks, transport)
    }.await;
    super::finish_transaction(conn, result).await
}

#[instrument(skip(storage, completion), fields(%task_id, worker_id))]
pub(super) async fn complete(
    storage: &SqliteStorage,
    task_id: Uuid,
    claim: &WorkerClaim,
    completion: &crate::worker_outcome::WorkerCompletion,
) -> Result<bool, StorageError> {
    completion.validate_stored()?;
    let output = &completion.output;
    let epoch = i64::try_from(claim.claim_epoch)
        .map_err(|_| StorageError::Constraint("worker claim epoch exceeds SQL range".into()))?;
    let mut tx = begin_immediate(&storage.pool).await?;
    let result = async {
    if !super::worker_callbacks::authorized_on(&mut tx, task_id, claim, completion.callback.as_ref()).await? {
        return Ok(false);
    }

    let result = sqlx::query(concat!("UPDATE worker_tasks SET state='completed', output=?3, completed_at=?4 WHERE id=?1 AND worker_id=?2 AND state='claimed' AND claim_epoch=?5 AND ", workflow_deadline_live!()))
        .bind(task_id.to_string())
        .bind(&claim.worker_id)
        .bind(serde_json::to_string(output)?)
        .bind(ts(Utc::now()))
        .bind(epoch)
        .execute(&mut *tx)
        .await
        ?;
    let changed = result.rows_affected() > 0;
    if changed {
        super::worker_outcome::settle_on(&mut tx, task_id, completion).await?;
            super::worker_outcome::insert_on(&mut tx, task_id, claim, completion).await?;
        insert_attempt_events(
            &mut tx,
            &[transition_event(
                task_id,
                claim.claim_epoch,
                Some(claim.worker_id.clone()),
                WorkerAttemptEventKind::Completed,
                None,
            )],
        )
        .await?;
    }
    Ok(changed)
    }.await;
    super::finish_transaction(tx, result).await
}

#[instrument(skip(storage), fields(%task_id, worker_id, retryable))]
pub(super) async fn fail(
    storage: &SqliteStorage,
    task_id: Uuid,
    claim: &WorkerClaim,
    message: &str,
    retryable: bool,
) -> Result<bool, StorageError> {
    let mut tx = storage.pool.begin().await?;
    let result = sqlx::query(concat!("UPDATE worker_tasks SET state='failed', error_message=?3, error_retryable=?4, completed_at=?5 WHERE id=?1 AND worker_id=?2 AND state='claimed' AND claim_epoch=?6 AND ", workflow_deadline_live!()))
        .bind(task_id.to_string())
        .bind(&claim.worker_id)
        .bind(message)
        .bind(retryable as i32)
        .bind(ts(Utc::now()))
        .bind(crate::worker_claim::sql_counter(claim.claim_epoch)?)
        .execute(&mut *tx)
        .await
        ?;
    let changed = result.rows_affected() > 0;
    if changed {
        insert_attempt_events(
            &mut tx,
            &[transition_event(
                task_id,
                claim.claim_epoch,
                Some(claim.worker_id.clone()),
                WorkerAttemptEventKind::Failed,
                Some(message.to_string()),
            )],
        )
        .await?;
    }
    tx.commit().await?;
    Ok(changed)
}

pub(super) async fn heartbeat(
    storage: &SqliteStorage,
    task_id: Uuid,
    claim: &WorkerClaim,
) -> Result<bool, StorageError> {
    let result = sqlx::query(
        concat!("UPDATE worker_tasks SET heartbeat_at=CASE WHEN heartbeat_timeout_secs IS NULL THEN ?4
             ELSE strftime('%Y-%m-%dT%H:%M:%f+00:00','now') END WHERE id=?1 AND worker_id=?2 AND claim_epoch=?3 AND state='claimed' AND ", workflow_deadline_live!()),
    )
    .bind(task_id.to_string())
    .bind(&claim.worker_id)
    .bind(crate::worker_claim::sql_counter(claim.claim_epoch)?)
    .bind(ts(Utc::now()))
    .execute(&storage.pool)
    .await?;
    Ok(result.rows_affected() > 0)
}

pub(super) async fn checkpoint(
    storage: &SqliteStorage,
    task_id: Uuid,
    claim: &WorkerClaim,
    expected_seq: u64,
    checkpoint: &serde_json::Value,
) -> Result<Option<u64>, StorageError> {
    let expected = i64::try_from(expected_seq)
        .map_err(|_| StorageError::Query("checkpoint sequence exceeds INTEGER".into()))?;
    let next = expected
        .checked_add(1)
        .ok_or_else(|| StorageError::Query("checkpoint sequence overflow".into()))?;
    let result = sqlx::query(
        concat!("UPDATE worker_tasks
         SET heartbeat_at=CASE WHEN heartbeat_timeout_secs IS NULL THEN ?5
           ELSE strftime('%Y-%m-%dT%H:%M:%f+00:00','now') END, resume_checkpoint=?6, checkpoint_seq=?7
         WHERE id=?1 AND worker_id=?2 AND claim_epoch=?3 AND state='claimed' AND checkpoint_seq=?4 AND ", workflow_deadline_live!()),
    )
    .bind(task_id.to_string())
    .bind(&claim.worker_id)
    .bind(crate::worker_claim::sql_counter(claim.claim_epoch)?)
    .bind(expected)
    .bind(ts(Utc::now()))
    .bind(serde_json::to_string(checkpoint)?)
    .bind(next)
    .execute(&storage.pool)
    .await?;
    Ok((result.rows_affected() == 1).then_some(next as u64))
}

pub(super) async fn record_attempt_event(
    storage: &SqliteStorage,
    event: &WorkerTaskAttemptEvent,
) -> Result<(), StorageError> {
    let mut conn = storage.pool.acquire().await?;
    insert_attempt_events(&mut conn, std::slice::from_ref(event)).await
}

pub(super) async fn list_attempt_events(
    storage: &SqliteStorage,
    task_id: Uuid,
    limit: u32,
) -> Result<Vec<WorkerTaskAttemptEvent>, StorageError> {
    use std::str::FromStr;
    type Row = (
        String,
        String,
        i64,
        Option<String>,
        String,
        Option<String>,
        String,
    );
    let rows: Vec<Row> = sqlx::query_as("SELECT id,task_id,claim_epoch,worker_id,event,reason,created_at FROM worker_task_attempt_events WHERE task_id=?1 ORDER BY created_at ASC,id ASC LIMIT ?2")
        .bind(task_id.to_string()).bind(i64::from(limit.min(1000))).fetch_all(&storage.pool).await?;
    rows.into_iter()
        .map(
            |(id, task_id, epoch, worker_id, event, reason, created_at)| {
                Ok(WorkerTaskAttemptEvent {
                    id: Uuid::parse_str(&id).map_err(|e| StorageError::Query(e.to_string()))?,
                    task_id: Uuid::parse_str(&task_id)
                        .map_err(|e| StorageError::Query(e.to_string()))?,
                    claim_epoch: u64::try_from(epoch)
                        .map_err(|_| StorageError::Query("negative claim_epoch".into()))?,
                    worker_id,
                    event: WorkerAttemptEventKind::from_str(&event).map_err(StorageError::Query)?,
                    reason,
                    created_at: super::helpers::parse_ts(&created_at)?,
                })
            },
        )
        .collect()
}

pub(super) async fn delete(storage: &SqliteStorage, task_id: Uuid) -> Result<(), StorageError> {
    sqlx::query("DELETE FROM worker_tasks WHERE id=?1")
        .bind(task_id.to_string())
        .execute(&storage.pool)
        .await?;
    Ok(())
}

pub(super) async fn reap_stale(
    storage: &SqliteStorage,
    stale_threshold: Duration,
) -> Result<u64, StorageError> {
    let cutoff = Utc::now()
        - chrono::Duration::from_std(stale_threshold)
            .unwrap_or_else(|_| chrono::Duration::seconds(300));
    let mut conn = begin_immediate(&storage.pool).await?;
    let rows: Vec<(String, i64, Option<String>)> = sqlx::query_as(
        "SELECT id,claim_epoch,worker_id FROM worker_tasks WHERE state='claimed' AND heartbeat_timeout_secs IS NULL AND NOT wait_for_callback \
         AND (COALESCE(heartbeat_at, claimed_at) IS NULL \
              OR (lease_secs IS NULL AND COALESCE(heartbeat_at, claimed_at) < ?1) \
              OR (lease_secs IS NOT NULL \
                  AND julianday(COALESCE(heartbeat_at, claimed_at)) + lease_secs / 86400.0 < julianday(?2))) \
         AND NOT EXISTS (SELECT 1 FROM effect_receipts er \
                         WHERE er.id = worker_tasks.effect_id AND er.state IN ('dispatched','unknown'))",
    )
    .bind(ts(cutoff))
    .bind(ts(Utc::now()))
    .fetch_all(&mut *conn)
    .await?;
    if !rows.is_empty() {
        let mut update = sqlx::QueryBuilder::new(
            "UPDATE worker_tasks SET state='pending',worker_id=NULL,claimed_at=NULL,heartbeat_at=NULL,lease_secs=NULL,claimed_runtime_kind=NULL WHERE id IN (",
        );
        let mut ids = update.separated(",");
        for (id, _, _) in &rows {
            ids.push_bind(id);
        }
        ids.push_unseparated(")");
        update.build().execute(&mut *conn).await?;
    }
    let events: Vec<_> = rows
        .iter()
        .filter_map(|(id, epoch, worker)| {
            Some(transition_event(
                Uuid::parse_str(id).ok()?,
                u64::try_from(*epoch).ok()?,
                worker.clone(),
                WorkerAttemptEventKind::Reclaimed,
                Some("heartbeat lease expired".into()),
            ))
        })
        .collect();
    insert_attempt_events(&mut conn, &events).await?;
    conn.commit().await?;
    Ok(rows.len() as u64)
}

/// Fail worker tasks whose `timeout_ms` has elapsed since `created_at`.
pub(super) async fn expire_timed_out(storage: &SqliteStorage) -> Result<u64, StorageError> {
    let now = ts(Utc::now());
    let mut tx = storage.pool.begin().await?;
    let rows: Vec<(String, i64, Option<String>)> = sqlx::query_as(
        "UPDATE worker_tasks
         SET state='failed',
             error_message='task timed out (timeout_ms exceeded)',
             error_retryable=0,
             completed_at=?1
         WHERE state IN ('pending','claimed')
           AND timeout_ms IS NOT NULL
           AND datetime(created_at, '+' || (timeout_ms / 1000.0) || ' seconds') < datetime(?1)
         RETURNING id,claim_epoch,worker_id",
    )
    .bind(&now)
    .fetch_all(&mut *tx)
    .await?;
    let events: Vec<_> = rows
        .iter()
        .filter_map(|(id, epoch, worker)| {
            Some(transition_event(
                Uuid::parse_str(id).ok()?,
                u64::try_from(*epoch).ok()?,
                worker.clone(),
                WorkerAttemptEventKind::TimedOut,
                Some("timeout_ms exceeded".into()),
            ))
        })
        .collect();
    insert_attempt_events(&mut tx, &events).await?;
    tx.commit().await?;
    Ok(rows.len() as u64)
}

pub(super) async fn list_expired_leases(
    storage: &SqliteStorage,
    default_lease: Duration,
    limit: u32,
) -> Result<Vec<WorkerTask>, StorageError> {
    let now = Utc::now();
    let cutoff = now
        - chrono::Duration::from_std(default_lease)
            .unwrap_or_else(|_| chrono::Duration::seconds(300));
    let rows = sqlx::query(
        "SELECT * FROM worker_tasks WHERE state='claimed' AND heartbeat_timeout_secs IS NULL AND NOT wait_for_callback \
         AND (COALESCE(heartbeat_at, claimed_at) IS NULL \
              OR (lease_secs IS NULL AND COALESCE(heartbeat_at, claimed_at) < ?1) \
              OR (lease_secs IS NOT NULL \
                  AND julianday(COALESCE(heartbeat_at, claimed_at)) + lease_secs / 86400.0 < julianday(?2))) \
         ORDER BY COALESCE(heartbeat_at, claimed_at) ASC LIMIT ?3",
    )
    .bind(ts(cutoff))
    .bind(ts(now))
    .bind(i64::from(limit.min(1_000)))
    .fetch_all(&storage.pool)
    .await?;
    rows.iter().map(row_to_worker_task).collect()
}

pub(super) async fn list_timed_out(
    storage: &SqliteStorage,
    limit: u32,
) -> Result<Vec<WorkerTask>, StorageError> {
    let rows = sqlx::query(
        concat!("SELECT * FROM worker_tasks WHERE state IN ('pending','claimed') AND (
            (timeout_ms IS NOT NULL AND julianday(created_at) + timeout_ms / 86400000.0 <= julianday('now'))
            OR (state='claimed' AND heartbeat_timeout_secs IS NOT NULL AND NOT ", workflow_deadline_live!(), "))
         ORDER BY created_at ASC LIMIT ?1"),
    )
    .bind(i64::from(limit.min(1_000)))
    .fetch_all(&storage.pool)
    .await?;
    rows.iter().map(row_to_worker_task).collect()
}

/// Retry rows still awaiting dispatch, created before `created_before`.
/// Mirrors `postgres::workers::list_stranded_dispatches`.
pub(super) async fn list_stranded_dispatches(
    storage: &SqliteStorage,
    created_before: chrono::DateTime<Utc>,
    limit: u32,
) -> Result<Vec<WorkerTask>, StorageError> {
    let rows = sqlx::query(
        "SELECT * FROM worker_tasks WHERE state='pending' AND awaiting_dispatch=1 \
         AND julianday(created_at) < julianday(?1) ORDER BY created_at ASC LIMIT ?2",
    )
    .bind(ts(created_before))
    .bind(i64::from(limit.min(1_000)))
    .fetch_all(&storage.pool)
    .await?;
    rows.iter().map(row_to_worker_task).collect()
}

/// Bind a stranded retry row and make it claimable (fenced, idempotent).
/// Mirrors `postgres::workers::finalize_stranded_dispatch`.
pub(super) async fn finalize_stranded_dispatch(
    storage: &SqliteStorage,
    task_id: Uuid,
    attempt: u16,
    effect: Option<&crate::worker_invocation::WorkerDispatchEffect>,
    continuity_epoch: Option<u64>,
) -> Result<bool, StorageError> {
    let effect_id = effect.map(|proof| proof.effect_id);
    let mut tx = begin_immediate(&storage.pool).await?;
    let result=async {
        let held:Option<(String,Option<String>)>=sqlx::query_as("SELECT instance_id,effect_id FROM worker_tasks WHERE id=?1 AND attempt=?2 AND state='pending' AND awaiting_dispatch=1")
            .bind(task_id.to_string()).bind(i64::from(attempt)).fetch_optional(&mut *tx).await?;
        let Some((instance,existing))=held else {return Ok(false)};
        if existing.is_some() && existing != effect_id.map(|id|id.to_string()) {return Ok(false)}
        let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM task_instances WHERE id=?1 AND state='waiting')")
            .bind(&instance).fetch_one(&mut *tx).await?;
        if !waiting {return Ok(false)}
        let Some(source)=super::worker_invocations::recovery_source_on(&mut tx,&task_id.to_string(),effect,continuity_epoch).await? else {return Ok(false)};
        let epoch=source.continuity_epoch.map(i64::try_from).transpose().map_err(|_|StorageError::Constraint("worker epoch out of range".into()))?;
        let affected=sqlx::query("UPDATE worker_tasks SET effect_id=COALESCE(effect_id,?2),continuity_epoch=COALESCE(continuity_epoch,?3),awaiting_dispatch=0 WHERE id=?1 AND state='pending' AND awaiting_dispatch=1")
            .bind(task_id.to_string()).bind(effect_id.map(|id|id.to_string())).bind(epoch).execute(&mut *tx).await?.rows_affected();
        Ok(affected==1)
    }.await;
    super::finish_transaction(tx, result).await
}

/// Apply one fenced worker-task resolution atomically (see
/// `WorkerStore::resolve_worker_task`). Mirrors `postgres::workers::resolve`.
pub(super) async fn resolve(
    storage: &SqliteStorage,
    resolution: &orch8_types::worker::WorkerTaskResolution,
    evidence: &crate::worker_resolution::WorkerResolutionEvidence,
) -> Result<bool, StorageError> {
    use orch8_types::worker::WorkerTaskResolutionAction as Action;
    evidence.validate(resolution)?;

    let now = ts(Utc::now());
    let expected_epoch = i64::try_from(resolution.expected_claim_epoch)
        .map_err(|_| StorageError::Constraint("worker claim epoch out of range".into()))?;
    let fence = " WHERE id=?1 AND state=?2 AND claim_epoch=?3 AND (?4 IS NULL OR worker_id=?4)";
    let mut conn = begin_immediate(&storage.pool).await?;
    let result = async {
    // Validate the complete dispatch identity before mutating any task, node,
    // instance or attempt evidence. The writer lock keeps these reads stable.
    let block: Option<String> = sqlx::query_scalar(concat!(
        "SELECT block_id FROM worker_tasks WHERE id=?1 AND instance_id=?2 AND state=?3 AND claim_epoch=?4 AND (?5 IS NULL OR worker_id=?5)
         AND (state<>'claimed' OR (heartbeat_timeout_secs IS NULL AND NOT wait_for_callback) OR ", workflow_deadline_live!(), " <> ?6)"
    ))
    .bind(resolution.task_id.to_string())
    .bind(resolution.instance_id.to_string())
    .bind(resolution.expected_state.to_string())
    .bind(expected_epoch)
    .bind(resolution.expected_worker_id.as_deref())
    .bind(matches!(resolution.event, WorkerAttemptEventKind::TimedOut))
    .fetch_optional(&mut *conn).await?;
    let Some(block) = block else {
        return Ok(false);
    };
    let node_id = match &resolution.action {
        Action::Retry {
            retry_task,
            node_id,
            ..
        } => {
            if retry_task.instance_id != resolution.instance_id
                || retry_task.block_id.as_str() != block
            {
                return Ok(false);
            }
            *node_id
        }
        Action::FailNode { node_id, .. } => *node_id,
        _ => None,
    };
    if let Some(node_id) = node_id {
        let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM execution_tree WHERE id=?1 AND instance_id=?2 AND block_id=?3)")
            .bind(node_id.to_string()).bind(resolution.instance_id.to_string()).bind(&block)
            .fetch_one(&mut *conn).await?;
        if !valid {
            return Ok(false);
        }
    }
    let source = if matches!(&resolution.action, Action::FailTaskOnly) {
        None
    } else {
        let Some(source) =
            super::worker_invocations::source_on(&mut conn, &resolution.task_id.to_string())
                .await?
        else {
            return Ok(false);
        };
        if matches!(
            &resolution.action,
            Action::Retry { .. } | Action::FailNode { .. }
        ) && !source.accepts_node(node_id)
        {
            return Ok(false);
        }
        if let Action::Retry {
            retry_task,
            retry_output,
            ..
        } = &resolution.action
        {
            source.validate_retry_task(retry_task)?;
            source.validate_retry_output(retry_output.as_deref())?;
        }
        Some(source)
    };
    let report_source=super::worker_resolution::capture_on(&mut conn,resolution.task_id).await?;
    let affected = match &resolution.action {
        Action::Requeue => sqlx::query(AssertSqlSafe(format!(
            "UPDATE worker_tasks SET state='pending', worker_id=NULL, claimed_at=NULL, \
             heartbeat_at=NULL, lease_secs=NULL, claimed_runtime_kind=NULL{fence}"
        )))
        .bind(resolution.task_id.to_string())
        .bind(resolution.expected_state.to_string())
        .bind(expected_epoch)
        .bind(resolution.expected_worker_id.as_deref())
        .execute(&mut *conn)
        .await?
        .rows_affected(),
        Action::Retry { .. } => {
            sqlx::query(AssertSqlSafe(format!("DELETE FROM worker_tasks{fence}")))
                .bind(resolution.task_id.to_string())
                .bind(resolution.expected_state.to_string())
                .bind(expected_epoch)
                .bind(resolution.expected_worker_id.as_deref())
                .execute(&mut *conn)
                .await?
                .rows_affected()
        }
        Action::FailNode { .. } | Action::FailInstance | Action::FailTaskOnly => {
            sqlx::query(AssertSqlSafe(format!(
                "UPDATE worker_tasks SET state='failed', error_message=?5, error_retryable=?6, \
             completed_at=?7{fence}"
            )))
            .bind(resolution.task_id.to_string())
            .bind(resolution.expected_state.to_string())
            .bind(expected_epoch)
            .bind(resolution.expected_worker_id.as_deref())
            .bind(crate::worker_resolution::diagnostic_reason(&resolution.reason).as_ref())
            .bind(i64::from(resolution.retryable))
            .bind(&now)
            .execute(&mut *conn)
            .await?
            .rows_affected()
        }
    };
    if affected != 1 {
        return Ok(false);
    }
    super::worker_resolution::record_on(&mut conn,&report_source,resolution,evidence).await?;
    apply_resolution_action_on(&mut conn,resolution.instance_id,&resolution.action,source.as_ref()).await?;
    insert_attempt_events(
        &mut conn,
        &[transition_event(
            resolution.task_id,
            resolution.expected_claim_epoch,
            report_source.worker_id.clone(),
            resolution.event,
            Some(crate::worker_resolution::diagnostic_reason(&resolution.reason).into_owned()),
        )],
    )
    .await?;
    Ok(true)
    }.await;
    super::finish_transaction(conn, result).await
}

/// Wake a non-terminal, non-paused instance (see the Postgres twin).
async fn schedule_live_instance(
    conn: &mut sqlx::SqliteConnection,
    instance_id: &str,
    fire_at: &str,
    now: &str,
) -> Result<(), StorageError> {
    sqlx::query(
        "UPDATE task_instances SET state='scheduled', next_fire_at=?2, updated_at=?3 \
         WHERE id=?1 AND state NOT IN ('completed','failed','cancelled','paused')",
    )
    .bind(instance_id)
    .bind(fire_at)
    .bind(now)
    .execute(conn)
    .await?;
    Ok(())
}

pub(super) async fn cancel_for_block(
    storage: &SqliteStorage,
    instance_id: Uuid,
    block_id: &str,
) -> Result<u64, StorageError> {
    // Delete all rows for (instance_id, block_id) regardless of state.
    // Mirrors postgres::workers::cancel_for_block — iteration reset in
    // ForEach/Loop must remove `completed` rows so the next iteration's
    // INSERT isn't dropped by UNIQUE(instance_id, block_id).
    let mut tx = storage.pool.begin().await?;
    let rows: Vec<(String, i64, Option<String>)> = sqlx::query_as("DELETE FROM worker_tasks WHERE instance_id=?1 AND block_id=?2 RETURNING id,claim_epoch,worker_id")
        .bind(instance_id.to_string())
        .bind(block_id)
        .fetch_all(&mut *tx)
        .await?;
    let events: Vec<_> = rows
        .iter()
        .filter_map(|(id, epoch, worker)| {
            Some(transition_event(
                Uuid::parse_str(id).ok()?,
                u64::try_from(*epoch).ok()?,
                worker.clone(),
                WorkerAttemptEventKind::Cancelled,
                Some("workflow branch cancelled or reset".into()),
            ))
        })
        .collect();
    insert_attempt_events(&mut tx, &events).await?;
    tx.commit().await?;
    Ok(rows.len() as u64)
}

/// Batch variant of [`cancel_for_block`]: single `DELETE ... IN (...)`
/// round-trip for an arbitrary set of block IDs under one instance.
pub(super) async fn cancel_for_blocks(
    storage: &SqliteStorage,
    instance_id: Uuid,
    block_ids: &[String],
) -> Result<u64, StorageError> {
    if block_ids.is_empty() {
        return Ok(0);
    }
    let mut tx = storage.pool.begin().await?;
    let changed = cancel_for_blocks_on(&mut tx, instance_id, block_ids).await?;
    tx.commit().await?;
    Ok(changed)
}

pub(super) async fn cancel_for_blocks_on(
    conn: &mut sqlx::SqliteConnection,
    instance_id: Uuid,
    block_ids: &[String],
) -> Result<u64, StorageError> {
    if block_ids.is_empty() {
        return Ok(0);
    }
    let mut qb = sqlx::QueryBuilder::new("DELETE FROM worker_tasks WHERE instance_id=");
    qb.push_bind(instance_id.to_string());
    qb.push(" AND block_id IN (");
    let mut sep = qb.separated(", ");
    for bid in block_ids {
        sep.push_bind(bid);
    }
    sep.push_unseparated(") RETURNING id,claim_epoch,worker_id");
    let rows: Vec<(String, i64, Option<String>)> =
        qb.build_query_as().fetch_all(&mut *conn).await?;
    let events: Vec<_> = rows
        .iter()
        .filter_map(|(id, epoch, worker)| {
            Some(transition_event(
                Uuid::parse_str(id).ok()?,
                u64::try_from(*epoch).ok()?,
                worker.clone(),
                WorkerAttemptEventKind::Cancelled,
                Some("workflow branches cancelled or reset".into()),
            ))
        })
        .collect();
    insert_attempt_events(&mut *conn, &events).await?;
    Ok(rows.len() as u64)
}

pub(super) async fn list(
    storage: &SqliteStorage,
    filter: &orch8_types::worker_filter::WorkerTaskFilter,
    pagination: &orch8_types::filter::Pagination,
) -> Result<Vec<WorkerTask>, StorageError> {
    let mut qb = sqlx::QueryBuilder::new("SELECT * FROM worker_tasks WHERE 1=1");
    if let Some(ref tid) = filter.tenant_id {
        qb.push(" AND instance_id IN (SELECT id FROM task_instances WHERE tenant_id=");
        qb.push_bind(tid.as_str());
        qb.push(")");
    }
    if let Some(ref states) = filter.states
        && !states.is_empty()
    {
        qb.push(" AND state IN (");
        let mut separated = qb.separated(",");
        for state in states {
            separated.push_bind(state.to_string());
        }
        separated.push_unseparated(")");
    }
    if let Some(ref handler) = filter.handler_name {
        qb.push(" AND handler_name=");
        qb.push_bind(handler);
    }
    if let Some(ref wid) = filter.worker_id {
        qb.push(" AND worker_id=");
        qb.push_bind(wid);
    }
    if let Some(ref queue) = filter.queue_name {
        qb.push(" AND queue_name=");
        qb.push_bind(queue);
    }
    if filter.default_queue {
        qb.push(" AND queue_name IS NULL");
    }
    if let Some(instance_id) = filter.instance_id {
        qb.push(" AND instance_id=");
        qb.push_bind(instance_id.into_uuid().to_string());
    }
    if pagination.sort_ascending {
        qb.push(" ORDER BY created_at ASC");
    } else {
        qb.push(" ORDER BY created_at DESC");
    }

    let limit = i64::from(pagination.limit.min(1000));
    let offset = i64::try_from(pagination.offset).unwrap_or(i64::MAX);

    qb.push(" LIMIT ");
    qb.push_bind(limit);
    qb.push(" OFFSET ");
    qb.push_bind(offset);

    let rows = qb.build().fetch_all(&storage.pool).await?;
    rows.iter().map(row_to_worker_task).collect()
}

pub(super) async fn stats(
    storage: &SqliteStorage,
    tenant_id: Option<&orch8_types::ids::TenantId>,
    window_secs: Option<u32>,
) -> Result<orch8_types::worker_filter::WorkerTaskStats, StorageError> {
    let mut cqb = sqlx::QueryBuilder::new(
        "SELECT state, handler_name, COUNT(*) as cnt FROM worker_tasks WHERE 1=1",
    );
    if let Some(tid) = tenant_id {
        cqb.push(" AND instance_id IN (SELECT id FROM task_instances WHERE tenant_id=");
        cqb.push_bind(tid.as_str());
        cqb.push(")");
    }
    if let Some(secs) = window_secs {
        // Terminal rows only count inside the window; live gauges always count.
        let cutoff = ts(Utc::now() - chrono::Duration::seconds(i64::from(secs)));
        cqb.push(" AND (state NOT IN ('completed', 'failed') OR completed_at >= ");
        cqb.push_bind(cutoff);
        cqb.push(")");
    }
    cqb.push(" GROUP BY state, handler_name");

    let counts = cqb
        .build_query_as::<(String, String, i64)>()
        .fetch_all(&storage.pool)
        .await?;

    let mut by_state = HashMap::<String, u64>::new();
    let mut by_handler = HashMap::<String, HashMap<String, u64>>::new();
    for (state, handler, cnt) in counts {
        #[allow(clippy::cast_sign_loss)]
        let cnt = cnt.max(0) as u64;
        *by_state.entry(state.clone()).or_default() += cnt;
        *by_handler
            .entry(handler)
            .or_default()
            .entry(state)
            .or_default() += cnt;
    }

    let mut wqb = sqlx::QueryBuilder::new(
        "SELECT DISTINCT worker_id FROM worker_tasks WHERE state = 'claimed' AND worker_id IS NOT NULL",
    );
    if let Some(tid) = tenant_id {
        wqb.push(" AND instance_id IN (SELECT id FROM task_instances WHERE tenant_id=");
        wqb.push_bind(tid.as_str());
        wqb.push(")");
    }

    let workers = wqb
        .build_query_as::<(String,)>()
        .fetch_all(&storage.pool)
        .await?;

    let active_workers = workers.into_iter().map(|(w,)| w).collect();

    Ok(orch8_types::worker_filter::WorkerTaskStats {
        by_state,
        by_handler,
        active_workers,
    })
}

// === Worker Registry ===

pub(super) async fn upsert_registration(
    storage: &SqliteStorage,
    reg: &orch8_types::worker::WorkerRegistration,
) -> Result<(), StorageError> {
    sqlx::query(
        "INSERT INTO worker_registrations (worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots)
         VALUES (?1,?2,?3,?4,?5,?6,?7)
         ON CONFLICT(worker_id, handler_name) DO UPDATE
         SET queue_name = excluded.queue_name,
             version = excluded.version,
             tenant_id = excluded.tenant_id,
             last_seen_at = excluded.last_seen_at,
             available_poll_slots = excluded.available_poll_slots
         WHERE COALESCE(worker_registrations.tenant_id, '') =
               COALESCE(excluded.tenant_id, '')",
    )
    .bind(&reg.worker_id)
    .bind(&reg.handler_name)
    .bind(&reg.queue_name)
    .bind(&reg.version)
    .bind(&reg.tenant_id)
    .bind(ts(reg.last_seen_at))
    .bind(reg.available_poll_slots.and_then(|slots| i32::try_from(slots).ok()))
    .execute(&storage.pool)
    .await?;
    Ok(())
}

pub(super) async fn list_registrations(
    storage: &SqliteStorage,
    seen_within_secs: Option<i64>,
) -> Result<Vec<orch8_types::worker::WorkerRegistration>, StorageError> {
    type Row = (
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        String,
        Option<i32>,
    );
    let rows: Vec<Row> = if let Some(secs) = seen_within_secs {
        let cutoff = ts(Utc::now() - chrono::Duration::seconds(secs));
        sqlx::query_as(
            "SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
             FROM (
                SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
                FROM worker_registrations
                UNION ALL
                SELECT worker_id, handler_name, NULLIF(queue_name, ''), version, NULLIF(tenant_id, ''), last_seen_at, available_poll_slots
                FROM worker_route_observations
             ) AS registrations
             WHERE last_seen_at >= ?1
             ORDER BY last_seen_at DESC",
        )
        .bind(cutoff)
        .fetch_all(&storage.pool)
        .await?
    } else {
        sqlx::query_as(
            "SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
             FROM (
                SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
                FROM worker_registrations
                UNION ALL
                SELECT worker_id, handler_name, NULLIF(queue_name, ''), version, NULLIF(tenant_id, ''), last_seen_at, available_poll_slots
                FROM worker_route_observations
             ) AS registrations
             ORDER BY last_seen_at DESC",
        )
        .fetch_all(&storage.pool)
        .await?
    };
    rows.into_iter()
        .map(
            |(
                worker_id,
                handler_name,
                queue_name,
                version,
                tenant_id,
                last_seen_at,
                available_poll_slots,
            )| {
                Ok(orch8_types::worker::WorkerRegistration {
                    worker_id,
                    handler_name,
                    queue_name,
                    version,
                    tenant_id,
                    last_seen_at: super::helpers::parse_ts(&last_seen_at)?,
                    available_poll_slots: available_poll_slots
                        .and_then(|slots| u32::try_from(slots).ok()),
                })
            },
        )
        .collect()
}

pub(super) async fn claimed_counts_by_worker(
    storage: &SqliteStorage,
    tenant_id: Option<&orch8_types::ids::TenantId>,
) -> Result<Vec<(String, i64)>, StorageError> {
    let rows: Vec<(String, i64)> = if let Some(tenant_id) = tenant_id {
        sqlx::query_as(
            "SELECT wt.worker_id, COUNT(*)
             FROM worker_tasks wt
             JOIN task_instances ti ON ti.id = wt.instance_id
             WHERE wt.state = 'claimed' AND wt.worker_id IS NOT NULL
               AND ti.tenant_id = ?1
             GROUP BY wt.worker_id",
        )
        .bind(tenant_id.as_str())
        .fetch_all(&storage.pool)
        .await?
    } else {
        sqlx::query_as(
            "SELECT worker_id, COUNT(*) FROM worker_tasks
             WHERE state = 'claimed' AND worker_id IS NOT NULL
             GROUP BY worker_id",
        )
        .fetch_all(&storage.pool)
        .await?
    };
    Ok(rows)
}

pub(super) async fn apply_resolution_action_on(
    conn: &mut sqlx::SqliteConnection,
    instance: orch8_types::ids::InstanceId,
    action: &orch8_types::worker::WorkerTaskResolutionAction,
    source: Option<&crate::worker_invocation::WorkerInvocation>,
) -> Result<(), StorageError> {
    use orch8_types::worker::WorkerTaskResolutionAction as Action;
    let now = ts(Utc::now());
    let instance_id = instance.to_string();
    match action {
        Action::Requeue | Action::FailTaskOnly => {}
        Action::Retry {
            retry_task,
            retry_output,
            node_id,
            fire_at,
        } => {
            let source =
                source.ok_or_else(|| StorageError::Constraint("missing retry source".into()))?;
            super::worker_invocations::reserve_retry_on(&mut *conn, source, retry_task, *node_id)
                .await?;
            if let Some(output) = retry_output.as_deref() {
                super::outputs::save_on(&mut *conn, output).await?;
            }
            schedule_live_instance(&mut *conn, &instance_id, &ts(*fire_at), &now).await?;
        }
        Action::FailNode {
            node_id,
            fire_at,
            failure_output,
        } => {
            if let Some(output) = failure_output.as_deref() {
                let source = source
                    .ok_or_else(|| StorageError::Constraint("missing failure source".into()))?;
                source.validate_resolution_output(Some(output), "__error__")?;
                super::outputs::save_on(&mut *conn, output).await?;
            }
            if let Some(node_id) = node_id {
                sqlx::query(
                "UPDATE execution_tree SET state='failed', completed_at=COALESCE(completed_at, ?2) \
                 WHERE id=?1 AND state IN ('running','waiting')",
            )
            .bind(node_id.into_uuid().to_string())
            .bind(&now)
            .execute(&mut *conn)
            .await?;
            }
            schedule_live_instance(&mut *conn, &instance_id, &ts(*fire_at), &now).await?;
        }
        Action::FailInstance => {
            sqlx::query(
                "UPDATE task_instances SET state='failed', next_fire_at=NULL, updated_at=?2 \
                 WHERE id=?1 AND state NOT IN ('completed','failed','cancelled')",
            )
            .bind(&instance_id)
            .bind(&now)
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}
