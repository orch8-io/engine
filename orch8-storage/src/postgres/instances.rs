use std::collections::HashMap;

use chrono::DateTime;
use chrono::Utc;
use sqlx::Row;

use orch8_types::error::StorageError;
use orch8_types::filter::InstanceFilter;

use orch8_types::ids::InstanceId;
use orch8_types::ids::TenantId;
use orch8_types::instance::InstanceState;
use orch8_types::instance::TaskInstance;

use super::PostgresStorage;

use super::rows::InstanceRow;

/// Canonical `task_instances` INSERT statement. Kept as a single string so
/// that adding a column requires editing exactly one place per backend. All
/// per-row insert sites (`create`, `create_externalized`,
/// `create_instance_with_dedupe`) bind via [`bind_instance_insert`].
pub(super) const INSTANCE_INSERT_SQL: &str = r"
    INSERT INTO task_instances
        (id, sequence_id, tenant_id, namespace, state, next_fire_at,
         priority, timezone, metadata, context,
         concurrency_key, max_concurrency, idempotency_key,
         session_id, parent_instance_id, budget,
         created_at, updated_at, sub_tenant, claimed_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
";

/// Bind a `TaskInstance` to an already-prepared query in the canonical column
/// order used by [`INSTANCE_INSERT_SQL`]. Serializes `context` up front so the
/// returned `Query` is `'q`-bound to owned data.
pub(super) fn bind_instance_insert<'q>(
    q: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    inst: &'q TaskInstance,
    context_json: &'q serde_json::Value,
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    q.bind(inst.id.into_uuid())
        .bind(inst.sequence_id.into_uuid())
        .bind(inst.tenant_id.as_str())
        .bind(inst.namespace.as_str())
        .bind(inst.state.to_string())
        .bind(inst.next_fire_at)
        .bind(inst.priority as i16)
        .bind(&inst.timezone)
        .bind(&inst.metadata)
        .bind(context_json)
        .bind(&inst.concurrency_key)
        .bind(super::rows::max_concurrency_bind(inst.max_concurrency))
        .bind(&inst.idempotency_key)
        .bind(inst.session_id)
        .bind(
            inst.parent_instance_id
                .map(orch8_types::InstanceId::into_uuid),
        )
        .bind(
            inst.budget
                .as_ref()
                .and_then(|b| serde_json::to_value(b).ok()),
        )
        .bind(inst.created_at)
        .bind(inst.updated_at)
        .bind(inst.sub_tenant.as_deref())
        .bind(
            matches!(inst.state, InstanceState::Running | InstanceState::Waiting)
                .then_some(inst.updated_at),
        )
}

/// Active-instance count for admission, capped at `$2` rows. Runs under the
/// tenant advisory lock, so an unbounded `COUNT(*)` made every create of a
/// large tenant pay O(active) (measured: ~80 ms single-threaded at 700k
/// active rows, 1.5 ms when capped at 10k) while holding up that tenant's
/// other creates. Served by `idx_task_instances_tenant_state_updated`
/// (index-only).
pub(super) const ACTIVE_COUNT_BOUNDED_SQL: &str = "SELECT COUNT(*) FROM (SELECT 1 FROM task_instances \
     WHERE tenant_id=$1 AND state IN ('scheduled','running','waiting','paused') LIMIT $2) active";

pub(super) async fn insert_batch_tx(
    transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    instances: &[TaskInstance],
) -> Result<u64, StorageError> {
    let mut count = 0u64;
    for chunk in instances.chunks(500) {
        // Pre-serialize JSON values outside the closure so failures propagate.
        let rows: Vec<_> = chunk
            .iter()
            .map(|inst| {
                Ok::<_, StorageError>({
                    let context = super::json_encoding::encode_context(&inst.context)?;
                    let budget = inst.budget.as_ref().map(serde_json::to_value).transpose()?;
                    (context, budget)
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let mut qb = sqlx::QueryBuilder::new(
            r"INSERT INTO task_instances
                (id, sequence_id, tenant_id, namespace, state, next_fire_at,
                 priority, timezone, metadata, context,
                 concurrency_key, max_concurrency, idempotency_key,
                 session_id, parent_instance_id, budget,
                 created_at, updated_at, sub_tenant, claimed_at) ",
        );
        qb.push_values(
            chunk.iter().zip(rows.iter()),
            |mut b, (inst, (context, budget))| {
                b.push_bind(inst.id.into_uuid())
                    .push_bind(inst.sequence_id.into_uuid())
                    .push_bind(inst.tenant_id.as_str())
                    .push_bind(inst.namespace.as_str())
                    .push_bind(inst.state.to_string())
                    .push_bind(inst.next_fire_at)
                    .push_bind(inst.priority as i16)
                    .push_bind(&inst.timezone)
                    .push_bind(&inst.metadata)
                    .push_bind(context)
                    .push_bind(&inst.concurrency_key)
                    .push_bind(super::rows::max_concurrency_bind(inst.max_concurrency))
                    .push_bind(&inst.idempotency_key)
                    .push_bind(inst.session_id)
                    .push_bind(
                        inst.parent_instance_id
                            .map(orch8_types::InstanceId::into_uuid),
                    )
                    .push_bind(budget.as_ref())
                    .push_bind(inst.created_at)
                    .push_bind(inst.updated_at)
                    .push_bind(inst.sub_tenant.as_deref())
                    .push_bind(
                        matches!(inst.state, InstanceState::Running | InstanceState::Waiting)
                            .then_some(inst.updated_at),
                    );
            },
        );
        let result = qb.build().execute(&mut **transaction).await?;
        count += result.rows_affected();
    }

    Ok(count)
}

pub(super) const COORDINATION_ALLOWED: &str = "caller.tenant_id = $2
    AND target.tenant_id = caller.tenant_id
    AND (caller.sub_tenant IS NULL OR caller.sub_tenant = target.sub_tenant)";

pub(super) async fn get_on(
    conn: &mut sqlx::PgConnection,
    id: InstanceId,
) -> Result<Option<TaskInstance>, StorageError> {
    let row = sqlx::query_as::<_, InstanceRow>(
        r"SELECT id, sequence_id, tenant_id, namespace, state, next_fire_at,
                  priority, timezone, metadata, context,
                  concurrency_key, max_concurrency, idempotency_key,
                  session_id, parent_instance_id, budget, created_at, updated_at, claimed_at, sub_tenant
           FROM task_instances WHERE id = $1",
    )
    .bind(id.into_uuid())
    .fetch_optional(&mut *conn)
    .await?;
    row.map(InstanceRow::into_instance).transpose()
}

/// Stamp claims from the same clock the stale reaper uses, then advance past
/// the prior token even when a virtual scheduler clock stands still.
pub(super) async fn next_claim_timestamp(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    previous_claim: Option<DateTime<Utc>>,
) -> Result<DateTime<Utc>, StorageError> {
    let lease_now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut **tx)
        .await?;
    let claim_at = match previous_claim {
        Some(previous) => {
            let next = previous
                .checked_add_signed(chrono::Duration::microseconds(1))
                .ok_or_else(|| {
                    StorageError::Constraint("claim token timestamp exhausted".into())
                })?;
            lease_now.max(next)
        }
        None => lease_now,
    };
    // Postgres has microsecond precision. Return exactly the stored token.
    DateTime::<Utc>::from_timestamp_micros(claim_at.timestamp_micros())
        .ok_or_else(|| StorageError::Constraint("claim token timestamp exhausted".into()))
}

/// Filter candidates by `concurrency_key` / `max_concurrency` within a transaction.
pub(super) async fn filter_by_concurrency_pg(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    candidates: Vec<TaskInstance>,
) -> Result<Vec<TaskInstance>, StorageError> {
    // Concurrency keys are tenant-scoped: two tenants that happen to pick the
    // same key string must not share (or starve each other of) slots.
    let mut keyed: HashMap<(&str, &str), Vec<usize>> = HashMap::with_capacity(candidates.len() / 2);
    for (idx, inst) in candidates.iter().enumerate() {
        if let (Some(key), Some(_)) = (&inst.concurrency_key, inst.max_concurrency) {
            keyed
                .entry((inst.tenant_id.as_str(), key.as_str()))
                .or_default()
                .push(idx);
        }
    }

    if keyed.is_empty() {
        return Ok(candidates);
    }

    // Take a per-(tenant, key) advisory lock (scoped to this transaction;
    // released automatically on commit/rollback) *before* counting running
    // instances. Without this, two nodes claiming disjoint scheduled
    // instances that share a `concurrency_key` can each read the same "N
    // already running" count inside their own transaction and both admit up
    // to `max_concurrency` slots' worth, overshooting the cap (e.g. max=5, 3
    // running, two nodes each see 2 free slots and admit 2 → 7 running).
    // Keys are locked in sorted order so two transactions contending for an
    // overlapping key set always acquire locks in the same relative order,
    // ruling out deadlock.
    let mut keys: Vec<(&str, &str)> = keyed.keys().copied().collect();
    keys.sort_unstable();
    for (tenant, key) in &keys {
        // hashtextextended: 64-bit key — the 32-bit hashtext() collided often
        // enough to falsely serialize unrelated concurrency keys. The tenant
        // is length-prefixed so ("a:b", "c") and ("a", "b:c") differ.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!("{}:{tenant}:{key}", tenant.len()))
            .execute(&mut **tx)
            .await?;
    }

    // Batch-fetch running counts for all (tenant, key) pairs in a single
    // query instead of N separate COUNT queries.
    let (tenants, key_names): (Vec<&str>, Vec<&str>) = keys.iter().copied().unzip();
    let rows = sqlx::query(
        "SELECT tenant_id, concurrency_key, COUNT(*) as cnt FROM task_instances \
         WHERE (tenant_id, concurrency_key) IN (SELECT * FROM UNNEST($1::text[], $2::text[])) \
           AND state = 'running' \
         GROUP BY tenant_id, concurrency_key",
    )
    .bind(&tenants)
    .bind(&key_names)
    .fetch_all(&mut **tx)
    .await?;

    let running_counts: HashMap<(String, String), i64> = rows
        .into_iter()
        .map(|r| {
            (
                (
                    r.get::<String, _>("tenant_id"),
                    r.get::<String, _>("concurrency_key"),
                ),
                r.get::<i64, _>("cnt"),
            )
        })
        .collect();

    let mut excluded = Vec::new();
    for (&(tenant, key), indices) in &keyed {
        let max = candidates[indices[0]].max_concurrency.unwrap_or(u32::MAX);
        let already_running = running_counts
            .get(&(tenant.to_owned(), key.to_owned()))
            .copied()
            .unwrap_or(0);

        #[allow(clippy::cast_possible_truncation)]
        let slots = (i64::from(max) - already_running).max(0) as usize;
        if slots < indices.len() {
            for &idx in &indices[slots..] {
                excluded.push(idx);
            }
        }
    }

    excluded.sort_unstable();
    // ⚡ Bolt: Deduplicating the list of indices eliminates redundant comparisons
    // during the `binary_search` filtering phase, improving hot path performance.
    excluded.dedup();

    let mut idx = 0;
    let mut candidates = candidates;
    candidates.retain(|_| {
        let keep = excluded.binary_search(&idx).is_err();
        idx += 1;
        keep
    });

    Ok(candidates)
}

pub(super) async fn conditional_update_state_on(
    conn: &mut sqlx::PgConnection,
    id: InstanceId,
    expected_state: InstanceState,
    new_state: InstanceState,
    next_fire_at: Option<DateTime<Utc>>,
) -> Result<bool, StorageError> {
    let result = sqlx::query(
        r"
        UPDATE task_instances
        SET state = $2, next_fire_at = $3, updated_at = NOW()
        WHERE id = $1 AND state = $4
        ",
    )
    .bind(id.into_uuid())
    .bind(new_state.to_string())
    .bind(next_fire_at)
    .bind(expected_state.to_string())
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

pub(super) async fn write_lifecycle(
    store: &PostgresStorage,
    transition: crate::LifecycleTransition<'_>,
    audit: bool,
) -> Result<bool, StorageError> {
    let mut tx = store.pool.begin().await?;
    let tenant: Option<String> = sqlx::query_scalar(
        "UPDATE task_instances SET state=$2, next_fire_at=$3, updated_at=NOW()
         WHERE id=$1 AND state=$4 AND ($5::timestamptz IS NULL OR claimed_at=$5)
         RETURNING tenant_id",
    )
    .bind(transition.instance_id.into_uuid())
    .bind(transition.to.to_string())
    .bind(transition.next_fire_at)
    .bind(transition.from.to_string())
    .bind(transition.claim_token)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(tenant) = tenant else {
        tx.rollback().await?;
        return Ok(false);
    };
    if audit {
        let entry = orch8_types::audit::AuditLogEntry {
            id: uuid::Uuid::now_v7(),
            instance_id: transition.instance_id,
            tenant_id: TenantId::unchecked(tenant),
            event_type: "state_transition".into(),
            from_state: Some(transition.from.to_string()),
            to_state: Some(transition.to.to_string()),
            block_id: None,
            details: serde_json::Value::Null,
            created_at: Utc::now(),
        };
        super::audit::append_on(&mut tx, &entry).await?;
    }
    if transition.to.is_terminal() {
        clear_deferred_cancel(&mut tx, transition.instance_id).await?;
    }
    for entry in transition.webhooks {
        super::webhook_outbox::park_tx(&mut tx, entry).await?;
    }
    if transition.to.is_terminal() && !transition.webhooks.is_empty() {
        super::terminal::mark_webhooks_on(&mut tx, transition.instance_id).await?;
    }
    tx.commit().await?;
    Ok(true)
}

pub(super) async fn clear_deferred_cancel(
    conn: &mut sqlx::PgConnection,
    id: InstanceId,
) -> Result<(), StorageError> {
    sqlx::query(
        "UPDATE signal_inbox SET deferred_cancel=FALSE WHERE instance_id=$1 AND deferred_cancel",
    )
    .bind(id.into_uuid())
    .execute(conn)
    .await?;
    Ok(())
}

pub(super) async fn update_context_cas_on(
    conn: &mut sqlx::PgConnection,
    id: InstanceId,
    context: &orch8_types::context::ExecutionContext,
    expected_updated_at: DateTime<Utc>,
) -> Result<bool, StorageError> {
    let ctx_json = super::json_encoding::encode_context(context)?;
    let result = sqlx::query(
        "UPDATE task_instances SET context = $2, updated_at = NOW() WHERE id = $1 AND updated_at = $3",
    )
    .bind(id.into_uuid())
    .bind(&ctx_json)
    .bind(expected_updated_at)
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

pub(super) async fn ensure_run_started_on(
    conn: &mut sqlx::PgConnection,
    id: InstanceId,
    run_id: &str,
    started_at: DateTime<Utc>,
) -> Result<(), StorageError> {
    let started_at_json = serde_json::to_value(started_at)?;
    // `#>` on an existing-but-JSON-null field returns the jsonb `null`
    // literal, not SQL NULL — COALESCE only skips SQL NULL, so without
    // NULLIF a freshly created instance (whose `runtime.run_id` /
    // `started_at` are present as JSON `null`, not absent) would never
    // pick up the first-writer's value at all.
    sqlx::query(
        "UPDATE task_instances \
         SET context = jsonb_set( \
                 jsonb_set(context, ARRAY['runtime', 'run_id'], \
                     COALESCE(NULLIF(context #> ARRAY['runtime', 'run_id'], 'null'::jsonb), to_jsonb($2::text)), true), \
                 ARRAY['runtime', 'started_at'], \
                 COALESCE(NULLIF(context #> ARRAY['runtime', 'started_at'], 'null'::jsonb), $3::jsonb), true), \
             updated_at = NOW() \
         WHERE id = $1",
    )
    .bind(id.into_uuid())
    .bind(run_id)
    .bind(started_at_json)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

pub(super) async fn reset_run_on(
    conn: &mut sqlx::PgConnection,
    id: InstanceId,
    run_id: &str,
) -> Result<(), StorageError> {
    sqlx::query(
        "UPDATE task_instances \
         SET context = jsonb_set( \
                 context, ARRAY['runtime'], \
                 COALESCE(context -> 'runtime', '{}'::jsonb) || jsonb_build_object( \
                     'run_id', $2::text, \
                     'total_steps_executed', 0, \
                     'current_step', NULL, \
                     'current_step_started_at', NULL, \
                     'started_at', NULL), true), \
             updated_at = NOW() \
         WHERE id = $1",
    )
    .bind(id.into_uuid())
    .bind(run_id)
    .execute(&mut *conn)
    .await?;
    clear_deferred_cancel(conn, id).await
}

/// Insert (or upsert) one `externalized_state` row inside an existing
/// transaction, choosing the compressed or inline representation based on
/// raw payload size.
pub(super) async fn insert_externalized_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    instance_id: InstanceId,
    ref_key: &str,
    payload: &serde_json::Value,
) -> Result<(), StorageError> {
    use crate::compression::{compress, should_compress, validate_payload_size};
    let raw = serde_json::to_vec(payload).map_err(StorageError::Serialization)?;
    validate_payload_size(raw.len())?;
    let raw_size = i64::try_from(raw.len()).unwrap_or(i64::MAX);

    if should_compress(raw.len()) {
        let compressed = compress(payload)?;
        sqlx::query(
            r"INSERT INTO externalized_state
                  (id, instance_id, ref_key, payload, payload_bytes, compression, size_bytes, created_at)
              VALUES ($1, $2, $3, NULL, $4, 'zstd', $5, NOW())
              ON CONFLICT (ref_key) DO UPDATE
                SET payload = NULL,
                    payload_bytes = EXCLUDED.payload_bytes,
                    compression = 'zstd',
                    size_bytes = EXCLUDED.size_bytes",
        )
        .bind(uuid::Uuid::now_v7())
        .bind(instance_id.into_uuid())
        .bind(ref_key)
        .bind(&compressed)
        .bind(raw_size)
        .execute(&mut **tx)
        .await?;
    } else {
        sqlx::query(
            r"INSERT INTO externalized_state
                  (id, instance_id, ref_key, payload, payload_bytes, compression, size_bytes, created_at)
              VALUES ($1, $2, $3, $4, NULL, NULL, $5, NOW())
              ON CONFLICT (ref_key) DO UPDATE
                SET payload = EXCLUDED.payload,
                    payload_bytes = NULL,
                    compression = NULL,
                    size_bytes = EXCLUDED.size_bytes",
        )
        .bind(uuid::Uuid::now_v7())
        .bind(instance_id.into_uuid())
        .bind(ref_key)
        .bind(payload)
        .bind(raw_size)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

pub(super) async fn merge_context_data_on(
    conn: &mut sqlx::PgConnection,
    id: InstanceId,
    key: &str,
    value: &serde_json::Value,
) -> Result<(), StorageError> {
    // Decode application sections under the row lock before merging. Runtime
    // predicates keep their structured JSONB form; application JSON stays exact.
    let raw: Option<serde_json::Value> =
        sqlx::query_scalar("SELECT context FROM task_instances WHERE id=$1 FOR UPDATE")
            .bind(id.into_uuid())
            .fetch_optional(&mut *conn)
            .await?;
    let Some(raw) = raw else { return Ok(()) };
    let mut context = super::json_encoding::decode_context(raw)?;
    if !context.data.is_object() {
        context.data = serde_json::json!({});
    }
    let mut value = value.clone();
    crate::externalizing::escape_literals(&mut value);
    context
        .data
        .as_object_mut()
        .expect("object initialized")
        .insert(key.to_owned(), value);
    sqlx::query("UPDATE task_instances SET context=$2,updated_at=NOW() WHERE id=$1")
        .bind(id.into_uuid())
        .bind(super::json_encoding::encode_context(&context)?)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

pub(super) async fn merge_metadata_on(
    conn: &mut sqlx::PgConnection,
    id: InstanceId,
    patch: &serde_json::Value,
) -> Result<(), StorageError> {
    sqlx::query(
        r"UPDATE task_instances
          SET metadata = COALESCE(metadata, '{}'::jsonb) || $2,
              updated_at = NOW()
          WHERE id = $1",
    )
    .bind(id.into_uuid())
    .bind(patch)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Run a filtered bulk UPDATE as a sequence of keyset-paged statements of at
/// most [`super::BULK_STATEMENT_BATCH`] rows, each committed on its own (L4-12).
/// A single statement over millions of rows outlived `statement_timeout`
/// after holding every row lock, then rolled back having done nothing. The
/// filter is repeated on the outer UPDATE so a row that changed after the
/// page was selected is re-checked, as the single statement did.
pub(super) async fn bulk_update_in_batches(
    filter: &InstanceFilter,
    extra: Option<&str>,
    set: impl Fn(&mut sqlx::QueryBuilder<sqlx::Postgres>),
    store: &PostgresStorage,
) -> Result<u64, StorageError> {
    let mut total = 0;
    let mut after: Option<uuid::Uuid> = None;
    loop {
        let mut page_qb = sqlx::QueryBuilder::new("SELECT id FROM task_instances WHERE 1=1");
        if let Some(extra) = extra {
            page_qb.push(" AND ").push(extra);
        }
        apply_instance_filter(&mut page_qb, filter);
        if let Some(after) = after {
            page_qb.push(" AND id > ").push_bind(after);
        }
        page_qb
            .push(" ORDER BY id LIMIT ")
            .push_bind(super::BULK_STATEMENT_BATCH);
        let page: Vec<uuid::Uuid> = page_qb.build_query_scalar().fetch_all(&store.pool).await?;
        let Some(last) = page.last().copied() else {
            return Ok(total);
        };

        let mut qb = sqlx::QueryBuilder::new("");
        set(&mut qb);
        qb.push(" WHERE id = ANY(")
            .push_bind(page.clone())
            .push(")");
        if let Some(extra) = extra {
            qb.push(" AND ").push(extra);
        }
        apply_instance_filter(&mut qb, filter);
        total += qb.build().execute(&store.pool).await?.rows_affected();

        if i64::try_from(page.len()).unwrap_or(i64::MAX) < super::BULK_STATEMENT_BATCH {
            return Ok(total);
        }
        after = Some(last);
    }
}

/// Apply `InstanceFilter` conditions to a query builder.
pub(super) fn apply_instance_filter(
    qb: &mut sqlx::QueryBuilder<sqlx::Postgres>,
    filter: &InstanceFilter,
) {
    if let Some(ref tid) = filter.tenant_id {
        qb.push(" AND tenant_id = ").push_bind(tid.as_str());
    }
    if let Some(ref ns) = filter.namespace {
        qb.push(" AND namespace = ").push_bind(ns.as_str());
    }
    if let Some(ref sid) = filter.sequence_id {
        qb.push(" AND sequence_id = ").push_bind(sid.into_uuid());
    }
    if let Some(ref states) = filter.states
        && !states.is_empty()
    {
        let state_strings: Vec<String> = states.iter().map(ToString::to_string).collect();
        qb.push(" AND state = ANY(")
            .push_bind(state_strings)
            .push(")");
    }
    if let Some(ref meta) = filter.metadata_filter {
        qb.push(" AND metadata @> ").push_bind(meta);
    }
    if let Some(ref p) = filter.priority {
        qb.push(" AND priority = ").push_bind(*p as i16);
    }
    if let Some(ref sub) = filter.sub_tenant {
        qb.push(" AND sub_tenant = ").push_bind(sub.clone());
    }
}

/// Terminal instances older than `cutoff` not yet artifact-swept. See
/// [`crate::ResourceStore::list_artifact_gc_candidates`].
pub(super) async fn list_artifact_gc_candidates(
    store: &PostgresStorage,
    cutoff: DateTime<Utc>,
    limit: u32,
) -> Result<Vec<InstanceId>, StorageError> {
    // The terminal-state set MUST match `InstanceState::is_terminal()`
    // (Completed / Failed / Cancelled, stored snake_case). Keep in sync if a
    // new terminal state is added — the SQLite twin carries the same list.
    let rows = sqlx::query(
        "SELECT id FROM task_instances \
         WHERE state::text IN ('completed','failed','cancelled') \
           AND updated_at < $1 \
           AND (metadata->>'_artifacts_gced') IS NULL \
           AND NOT EXISTS (SELECT 1 FROM worker_accepted_outcomes accepted WHERE accepted.tenant_id=task_instances.tenant_id AND accepted.instance_id=task_instances.id AND NOT EXISTS(SELECT 1 FROM worker_outcome_integrations applied WHERE applied.task_id=accepted.task_id)) \
           AND NOT EXISTS (SELECT 1 FROM terminal_intents ti WHERE ti.tenant_id=task_instances.tenant_id AND ti.instance_id=task_instances.id AND ti.status <> 'done') \
           AND NOT EXISTS (SELECT 1 FROM terminal_dispatches td WHERE td.tenant_id=task_instances.tenant_id AND td.instance_id=task_instances.id AND td.status <> 'done') \
           AND NOT EXISTS (SELECT 1 FROM worker_report_intents r WHERE r.tenant_id=task_instances.tenant_id AND NOT r.acked AND (r.instance_id=task_instances.id OR r.continuity_id IN (SELECT ce.continuity_id FROM continuity_executions ce WHERE ce.tenant_id=task_instances.tenant_id AND ce.record->>'current_instance_id'=task_instances.id::text))) \
           AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.tenant_id=task_instances.tenant_id AND cut.source_instance_id=task_instances.id AND cut.state IN ('captured','sealed')) \
           AND NOT EXISTS (SELECT 1 FROM continuity_executions ce JOIN capsule_source_cuts cut ON cut.tenant_id=ce.tenant_id AND cut.continuity_id=ce.continuity_id WHERE ce.tenant_id=task_instances.tenant_id AND ce.record->>'current_instance_id'=task_instances.id::text AND cut.state IN ('captured','sealed')) \
         ORDER BY updated_at ASC LIMIT $2",
    )
    .bind(cutoff)
    .bind(i64::from(limit))
    .fetch_all(&store.pool)
    .await?;
    let mut ids = Vec::with_capacity(rows.len());
    for row in &rows {
        let id: uuid::Uuid = row.get("id");
        ids.push(InstanceId::from_uuid(id));
    }
    Ok(ids)
}

/// See [`crate::ResourceStore::list_instance_gc_candidates`].
pub(super) async fn list_instance_gc_candidates(
    store: &PostgresStorage,
    cutoff: DateTime<Utc>,
    limit: u32,
) -> Result<Vec<InstanceId>, StorageError> {
    // Same terminal-state set as `list_artifact_gc_candidates` -- keep in
    // sync with `InstanceState::is_terminal()`. Spelled exactly like the
    // partial `idx_task_instances_terminal_updated` predicate (migration
    // 102) so the scan walks only old terminal rows, in order (L1-05). Runs
    // on the pool, outside the purge transaction.
    let ids: Vec<uuid::Uuid> = sqlx::query_scalar(
        "SELECT t.id FROM task_instances t \
         WHERE t.state IN ('completed', 'failed', 'cancelled') \
           AND t.updated_at < $1 \
           AND NOT EXISTS ( \
               SELECT 1 FROM task_instances p \
               WHERE p.id = t.parent_instance_id \
                 AND p.state NOT IN ('completed', 'failed', 'cancelled')) \
           AND NOT EXISTS ( \
               SELECT 1 FROM task_instances c \
               WHERE c.parent_instance_id = t.id) \
           AND NOT EXISTS (SELECT 1 FROM worker_accepted_outcomes accepted WHERE accepted.tenant_id=t.tenant_id AND accepted.instance_id=t.id AND NOT EXISTS(SELECT 1 FROM worker_outcome_integrations applied WHERE applied.task_id=accepted.task_id)) \
           AND NOT EXISTS (SELECT 1 FROM terminal_intents ti WHERE ti.tenant_id=t.tenant_id AND ti.instance_id=t.id AND ti.status <> 'done') \
           AND NOT EXISTS (SELECT 1 FROM terminal_dispatches td WHERE td.tenant_id=t.tenant_id AND td.instance_id=t.id AND td.status <> 'done') \
           AND NOT EXISTS (SELECT 1 FROM worker_report_intents r WHERE r.tenant_id=t.tenant_id AND NOT r.acked AND (r.instance_id=t.id OR r.continuity_id IN (SELECT ce.continuity_id FROM continuity_executions ce WHERE ce.tenant_id=t.tenant_id AND ce.record->>'current_instance_id'=t.id::text))) \
           AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.tenant_id=t.tenant_id AND cut.source_instance_id=t.id AND cut.state IN ('captured','sealed')) \
           AND NOT EXISTS (SELECT 1 FROM continuity_executions ce JOIN capsule_source_cuts cut ON cut.tenant_id=ce.tenant_id AND cut.continuity_id=ce.continuity_id WHERE ce.tenant_id=t.tenant_id AND ce.record->>'current_instance_id' = t.id::text AND cut.state IN ('captured','sealed')) \
           AND NOT EXISTS ( \
               SELECT 1 FROM effect_receipts r \
               WHERE r.tenant_id = t.tenant_id AND r.instance_id = t.id \
                 AND r.state IN ('dispatched', 'unknown')) \
           AND NOT EXISTS ( \
               SELECT 1 FROM continuity_executions ce \
               JOIN effect_receipts r ON r.tenant_id = ce.tenant_id \
                 AND r.continuity_id = ce.continuity_id \
               WHERE ce.tenant_id = t.tenant_id AND ce.record->>'current_instance_id' = t.id::text \
                 AND r.state IN ('dispatched', 'unknown')) \
         ORDER BY t.updated_at ASC LIMIT $2",
    )
    .bind(cutoff)
    .bind(i64::from(limit))
    .fetch_all(&store.pool)
    .await?;
    Ok(ids.into_iter().map(InstanceId::from_uuid).collect())
}

/// Continuity-scoped tables (FK to `continuity_executions`), children first.
/// Purged with the continuity whose current instance is deleted (L1-01).
const CONTINUITY_CHILD_TABLES: &[&str] = &[
    // Acknowledged reports detach this FK; pending reports fence GC eligibility.
    "worker_report_intents",
    "continuity_stream_frames",
    "continuity_streams",
    "capsule_source_cuts",
    "capsule_effect_imports",
    "continuity_effect_guards",
    "effect_attempt_bindings",
    "effect_receipts",
    "provenance_entries",
    "placement_decisions",
    "execution_handoffs",
    "execution_capsules",
    "continuation_grants",
    "invariant_results",
    "evaluation_scores",
    "attention_tasks",
    "budget_reservations",
    "continuity_locations",
    "what_if_runs",
    "live_migrations",
    "compensation_runs",
];

/// Fence existing effect evidence, then recheck ambiguity on a fresh snapshot.
async fn lock_gc_effects_and_filter_candidates(
    tx: &mut sqlx::PgConnection,
    ids: &[uuid::Uuid],
) -> Result<Vec<(uuid::Uuid, String)>, StorageError> {
    // Lock matching continuities before their receipts. The continuity FK
    // prevents new receipts being inserted into a scope we are deleting;
    // receipt locks also fence a Prepared -> Dispatched transition while GC
    // decides whether to retain its evidence. Use a fresh statement below
    // after any lock wait, so a concurrent committed transition is visible.
    let scopes: Vec<(String, uuid::Uuid)> = sqlx::query_as(
        "SELECT ce.tenant_id, ce.continuity_id FROM continuity_executions ce \
         JOIN ( \
           SELECT current.tenant_id, current.continuity_id FROM task_instances t \
           JOIN continuity_executions current ON current.tenant_id = t.tenant_id \
             AND current.record->>'current_instance_id' = t.id::text \
           WHERE t.id = ANY($1) \
           UNION \
           SELECT r.tenant_id, r.continuity_id FROM task_instances t \
           JOIN effect_receipts r ON r.tenant_id = t.tenant_id AND r.instance_id = t.id \
           WHERE t.id = ANY($1) \
         ) scopes USING (tenant_id, continuity_id) \
         ORDER BY ce.tenant_id, ce.continuity_id FOR UPDATE OF ce",
    )
    .bind(ids)
    .fetch_all(&mut *tx)
    .await?;
    let scope_tenants: Vec<&str> = scopes.iter().map(|(tenant, _)| tenant.as_str()).collect();
    let scope_ids: Vec<uuid::Uuid> = scopes.iter().map(|(_, id)| *id).collect();
    // Match guarded dispatch's receipt order to avoid a lock-order inversion.
    sqlx::query(
        "SELECT r.id FROM effect_receipts r \
         JOIN UNNEST($1::text[], $2::uuid[]) AS scope(tenant_id, continuity_id) \
           USING (tenant_id, continuity_id) \
         ORDER BY r.created_at, r.id FOR UPDATE OF r",
    )
    .bind(&scope_tenants)
    .bind(&scope_ids)
    .execute(&mut *tx)
    .await?;
    let rows: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT t.id, t.tenant_id FROM task_instances t WHERE t.id = ANY($1) \
           AND NOT EXISTS (SELECT 1 FROM worker_accepted_outcomes accepted WHERE accepted.tenant_id=t.tenant_id AND accepted.instance_id=t.id AND NOT EXISTS(SELECT 1 FROM worker_outcome_integrations applied WHERE applied.task_id=accepted.task_id)) \
           AND NOT EXISTS (SELECT 1 FROM terminal_intents ti WHERE ti.tenant_id=t.tenant_id AND ti.instance_id=t.id AND ti.status <> 'done') \
           AND NOT EXISTS (SELECT 1 FROM terminal_dispatches td WHERE td.tenant_id=t.tenant_id AND td.instance_id=t.id AND td.status <> 'done') \
           AND NOT EXISTS (SELECT 1 FROM worker_report_intents r WHERE r.tenant_id=t.tenant_id AND NOT r.acked AND (r.instance_id=t.id OR r.continuity_id IN (SELECT ce.continuity_id FROM continuity_executions ce WHERE ce.tenant_id=t.tenant_id AND ce.record->>'current_instance_id'=t.id::text))) \
           AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.tenant_id=t.tenant_id AND cut.source_instance_id=t.id AND cut.state IN ('captured','sealed')) \
           AND NOT EXISTS (SELECT 1 FROM continuity_executions ce JOIN capsule_source_cuts cut ON cut.tenant_id=ce.tenant_id AND cut.continuity_id=ce.continuity_id WHERE ce.tenant_id=t.tenant_id AND ce.record->>'current_instance_id' = t.id::text AND cut.state IN ('captured','sealed')) \
           AND NOT EXISTS ( \
               SELECT 1 FROM effect_receipts r \
               WHERE r.tenant_id = t.tenant_id AND r.instance_id = t.id \
                 AND r.state IN ('dispatched', 'unknown')) \
           AND NOT EXISTS ( \
               SELECT 1 FROM continuity_executions ce \
               JOIN effect_receipts r ON r.tenant_id = ce.tenant_id \
                 AND r.continuity_id = ce.continuity_id \
               WHERE ce.tenant_id = t.tenant_id AND ce.record->>'current_instance_id' = t.id::text \
                 AND r.state IN ('dispatched', 'unknown'))",
    )
    .bind(ids)
    .fetch_all(&mut *tx)
    .await?;

    Ok(rows)
}

/// Fence a GC batch before taking native locks, matching foreground authority writes.
pub(super) async fn lock_gc_native_candidates(
    tx: &mut sqlx::PgConnection,
    requested: &[uuid::Uuid],
) -> Result<Vec<(uuid::Uuid, String)>, StorageError> {
    // Namespace -> owner/receipts -> native. In particular, never hold a
    // native row while waiting for the owner that completion locks first.
    let candidates: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT t.id,t.tenant_id FROM task_instances t WHERE t.id=ANY($1) \
         AND t.state IN ('completed','failed','cancelled') \
         AND NOT EXISTS(SELECT 1 FROM terminal_intents ti WHERE ti.tenant_id=t.tenant_id AND ti.instance_id=t.id AND ti.status <> 'done') \
         AND NOT EXISTS(SELECT 1 FROM terminal_dispatches td WHERE td.tenant_id=t.tenant_id AND td.instance_id=t.id AND td.status <> 'done') \
         AND NOT EXISTS(SELECT 1 FROM task_instances p WHERE p.id=t.parent_instance_id \
             AND p.state NOT IN ('completed','failed','cancelled')) \
         ORDER BY t.tenant_id,t.id",
    )
    .bind(requested)
    .fetch_all(&mut *tx)
    .await?;
    let mut available = Vec::with_capacity(candidates.len());
    for (id, tenant) in candidates {
        if super::portable_effects::try_lock_instance_on(
            tx,
            &TenantId::unchecked(tenant),
            InstanceId::from_uuid(id),
        )
        .await?
        {
            available.push(id);
        }
    }
    let fenced = lock_gc_effects_and_filter_candidates(tx, &available).await?;
    let eligible: Vec<uuid::Uuid> = fenced.into_iter().map(|(id, _)| id).collect();
    // Recheck terminal/family state after owner and receipt waits. SKIP LOCKED
    // lets foreground native writes proceed without delaying the rest of GC.
    let rows: Vec<(uuid::Uuid, String)> = sqlx::query_as(
        "SELECT t.id,t.tenant_id FROM task_instances t WHERE t.id=ANY($1) \
         AND t.state IN ('completed','failed','cancelled') \
         AND NOT EXISTS(SELECT 1 FROM terminal_intents ti WHERE ti.tenant_id=t.tenant_id AND ti.instance_id=t.id AND ti.status <> 'done') \
         AND NOT EXISTS(SELECT 1 FROM terminal_dispatches td WHERE td.tenant_id=t.tenant_id AND td.instance_id=t.id AND td.status <> 'done') \
         AND NOT EXISTS(SELECT 1 FROM task_instances p WHERE p.id=t.parent_instance_id \
             AND p.state NOT IN ('completed','failed','cancelled')) \
         ORDER BY t.tenant_id,t.id FOR UPDATE OF t SKIP LOCKED",
    )
    .bind(&eligible)
    .fetch_all(&mut *tx)
    .await?;

    Ok(rows)
}

/// See [`crate::ResourceStore::purge_terminal_instances`].
pub(super) async fn purge_terminal_instances(
    store: &PostgresStorage,
    ids: &[InstanceId],
) -> Result<u64, StorageError> {
    if ids.is_empty() {
        return Ok(0);
    }
    let requested: Vec<uuid::Uuid> = ids.iter().map(|id| id.into_uuid()).collect();
    let mut tx = store.pool.begin().await?;

    let result = async {
        let mut rows = lock_gc_native_candidates(&mut tx, &requested).await?;

        // `task_instances.parent_instance_id` is a plain (NO ACTION) FK: a parent
        // with a child outside this batch cannot be deleted, and trying would
        // fail the whole batch (and every later one) with an FK violation.
        // Drop such parents until the set is closed under "children included".
        loop {
            let set: Vec<uuid::Uuid> = rows.iter().map(|(id, _)| *id).collect();
            let blocked: Vec<uuid::Uuid> = sqlx::query_scalar(
                "SELECT DISTINCT parent_instance_id FROM task_instances \
             WHERE parent_instance_id = ANY($1) AND NOT (id = ANY($1))",
            )
            .bind(&set)
            .fetch_all(&mut *tx)
            .await?;
            if blocked.is_empty() {
                break;
            }
            rows.retain(|(id, _)| !blocked.contains(id));
        }
        if rows.is_empty() {
            return Ok(0);
        }
        let ids: Vec<uuid::Uuid> = rows.iter().map(|(id, _)| *id).collect();
        let tenants: Vec<String> = rows.iter().map(|(_, t)| t.clone()).collect();
        let id_texts: Vec<String> = ids.iter().map(ToString::to_string).collect();

        // Worker-task attempt evidence has no FK (by design, migration 080), so
        // it must go before the worker_tasks cascade removes the task ids (L1-02).
        sqlx::query(
            "DELETE FROM worker_task_attempt_events \
         WHERE task_id IN (SELECT id FROM worker_tasks WHERE instance_id = ANY($1))",
        )
        .bind(&ids)
        .execute(&mut *tx)
        .await?;

        // The continuity record (and everything scoped to it) of every purged
        // instance that is still its current instance (L1-01). Matched through
        // the (tenant_id, record->>'current_instance_id') unique index.
        let continuities: Vec<(String, uuid::Uuid)> = sqlx::query_as(
            "SELECT ce.tenant_id, ce.continuity_id FROM continuity_executions ce \
         JOIN UNNEST($1::text[], $2::text[]) AS p(tenant_id, instance_id) \
           ON ce.tenant_id = p.tenant_id \
          AND ce.record->>'current_instance_id' = p.instance_id",
        )
        .bind(&tenants)
        .bind(&id_texts)
        .fetch_all(&mut *tx)
        .await?;
        if !continuities.is_empty() {
            let c_tenants: Vec<String> = continuities.iter().map(|(t, _)| t.clone()).collect();
            let c_ids: Vec<uuid::Uuid> = continuities.iter().map(|(_, c)| *c).collect();
            for table in CONTINUITY_CHILD_TABLES
                .iter()
                .copied()
                .chain(std::iter::once("continuity_executions"))
            {
                // Table names come from the constant list above, never input.
                let sql = format!(
                    "DELETE FROM {table} WHERE (tenant_id, continuity_id) IN \
                 (SELECT * FROM UNNEST($1::text[], $2::uuid[]))"
                );
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(&c_tenants)
                    .bind(&c_ids)
                    .execute(&mut *tx)
                    .await?;
            }
        }

        // `step_logs`, `usage_events`, `instance_kv_state` and `event_waits`
        // have no FK to `task_instances` on Postgres, so
        // they are not covered by the `ON DELETE CASCADE` the instance row
        // deletion below relies on for execution_tree / block_outputs /
        // signal_inbox / worker_tasks / checkpoints / externalized_state /
        // audit_log (all cascade -- see migrations 016 and 034).
        for sql in [
            "DELETE FROM step_logs WHERE instance_id = ANY($1)",
            "DELETE FROM usage_events WHERE instance_id = ANY($1)",
            "DELETE FROM instance_kv_state WHERE instance_id = ANY($1)",
            "DELETE FROM event_waits WHERE instance_id = ANY($1)",
        ] {
            sqlx::query(sql).bind(&ids).execute(&mut *tx).await?;
        }
        // Parent-scoped dedupe rows of a purged parent can never match again.
        sqlx::query(
            "DELETE FROM emit_event_dedupe \
         WHERE scope_kind = 'parent' AND scope_value = ANY($1::uuid[]::text[])",
        )
        .bind(&ids)
        .execute(&mut *tx)
        .await?;

        let result = sqlx::query("DELETE FROM task_instances WHERE id = ANY($1)")
            .bind(&ids)
            .execute(&mut *tx)
            .await?;

        Ok(result.rows_affected())
    }
    .await;
    super::finish_transaction(tx, result).await
}

/// Mark an instance artifact-swept (idempotent). See
/// [`crate::ResourceStore::mark_artifacts_gced`].
pub(super) async fn mark_artifacts_gced(
    store: &PostgresStorage,
    instance_id: InstanceId,
) -> Result<(), StorageError> {
    sqlx::query(
        "UPDATE task_instances \
         SET metadata = jsonb_set(COALESCE(metadata, '{}'::jsonb), '{_artifacts_gced}', 'true'::jsonb, true) \
         WHERE id = $1",
    )
    .bind(instance_id.into_uuid())
    .execute(&store.pool)
    .await?;
    Ok(())
}
