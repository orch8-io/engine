// Shared explicit policy lease/dispatch SQL; included by both backend adapters.
use chrono::{DateTime, Utc};
use orch8_types::{
    error::StorageError,
    terminal::{TerminalClaim, TerminalDispatch, TerminalPolicy},
};
use sqlx::{Row as _, ValueRef as _};

pub(super) async fn claim(
    store: &Store,
    now: DateTime<Utc>,
    until: DateTime<Utc>,
    limit: u32,
) -> Result<Vec<TerminalClaim>, StorageError> {
    super::release_activation::require(store).await?;
    if until <= now || until - now > chrono::Duration::minutes(5) {
        return Err(StorageError::Constraint("invalid terminal lease".into()));
    }
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut tx = begin(store).await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(claim_sql()))
        .bind(db_time(now))
        .bind(i64::from(limit.min(64)))
        .fetch_all(&mut *tx)
        .await?;
    let mut claims = Vec::with_capacity(rows.len());
    for row in rows {
        let snapshot_result = async {
            let mut snapshot = decode_snapshot(&row)?;
            let policy: &str = row.try_get("policy")?;
            if matches!(policy, "compensation" | "cleanup") && snapshot.evidence_rows {
                load_callback_evidence(
                    &mut tx,
                    &mut snapshot,
                    row.try_get("transition_version")?,
                    policy == "compensation",
                )
                .await?;
            } else if !matches!(policy, "compensation" | "cleanup") {
                snapshot.outputs.clear();
                snapshot.externalized.clear();
                snapshot.tree.clear();
                snapshot.kv = serde_json::json!({});
            }
            Ok::<_, StorageError>(snapshot)
        }
        .await;
        let Ok(snapshot) = snapshot_result else {
            // Quarantine a malformed retained record once; one bad legacy
            // instance must not block every later terminal policy.
            sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE terminal_intents SET status='ambiguous',claim_token=NULL,lease_until=NULL WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4")))
                    .bind(row.try_get::<String,_>("tenant_id")?).bind(row.try_get::<DbId,_>("instance_id")?).bind(row.try_get::<i64,_>("transition_version")?).bind(row.try_get::<String,_>("policy")?).execute(&mut *tx).await?;
            tracing::warn!(
                "terminal snapshot could not be decoded; policy retained as ambiguous for operator review"
            );
            continue;
        };
        let tenant_id = snapshot.instance.tenant_id.clone();
        let instance_id = snapshot.instance.id;
        let transition_version = row.try_get("transition_version")?;
        let policy = match row.try_get::<&str, _>("policy")? {
            "parent_wake" => TerminalPolicy::ParentWake,
            "compensation" => TerminalPolicy::Compensation,
            "cleanup" => TerminalPolicy::Cleanup,
            "webhook" => TerminalPolicy::Webhook,
            _ => return Err(StorageError::Constraint("unknown terminal policy".into())),
        };
        let token = uuid::Uuid::now_v7();
        sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE terminal_intents SET status='claimed',claim_token=?5,lease_until=?6 WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4")))
            .bind(tenant_id.as_str()).bind(db_id(instance_id.into_uuid())).bind(transition_version).bind(policy.as_str()).bind(db_id(token)).bind(db_time(until)).execute(&mut *tx).await?;
        claims.push(TerminalClaim {
            tenant_id,
            instance_id,
            transition_version,
            policy,
            token,
            lease_until: until,
            snapshot,
        });
    }
    tx.commit().await?;
    for claim in &mut claims {
        if claim.snapshot.evidence_rows
            && matches!(
                claim.policy,
                TerminalPolicy::Compensation | TerminalPolicy::Cleanup
            )
        {
            let keys = crate::terminal_externalized::referenced_keys(&claim.snapshot)
                .into_iter()
                .collect::<Vec<_>>();
            claim.snapshot.externalized = load_payloads(store, claim, &keys).await?;
        }
    }
    Ok(claims)
}

pub(super) async fn begin_dispatch(
    store: &Store,
    claim: &TerminalClaim,
    step: &str,
) -> Result<TerminalDispatch, StorageError> {
    if step.len() > 1024 {
        return Err(StorageError::Constraint(
            "terminal dispatch key too long".into(),
        ));
    }
    let mut tx = begin(store).await?;
    let outcome: Result<TerminalDispatch, StorageError> = async {
    // Renew immediately before each bounded callback and atomically verify the
    // frozen run still owns this terminal physical instance. Pending old runs
    // never dispatch against a replacement run.
    if !renew_current_on(&mut tx, claim).await? {
        return Err(StorageError::Conflict("terminal snapshot was replaced or lease lost".into()));
    }
    let inserted = sqlx::query(sqlx::AssertSqlSafe(sql("INSERT INTO terminal_dispatches(tenant_id,instance_id,transition_version,policy,step_key,status) SELECT ?1,?2,?3,?4,?5,'started' WHERE EXISTS(SELECT 1 FROM terminal_intents WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4 AND claim_token=?6 AND status='claimed' AND lease_until > ?7) ON CONFLICT DO NOTHING")))
        .bind(claim.tenant_id.as_str()).bind(db_id(claim.instance_id.into_uuid())).bind(claim.transition_version).bind(claim.policy.as_str()).bind(step).bind(db_id(claim.token)).bind(db_time(Utc::now())).execute(&mut *tx).await?.rows_affected();
    if inserted > 0 {
        return Ok(TerminalDispatch::Acquired);
    }
    let status: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql("SELECT status FROM terminal_dispatches WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4 AND step_key=?5")))
        .bind(claim.tenant_id.as_str()).bind(db_id(claim.instance_id.into_uuid())).bind(claim.transition_version).bind(claim.policy.as_str()).bind(step).fetch_optional(&mut *tx).await?;
    if status.as_deref() == Some("done") {
        return Ok(TerminalDispatch::Done);
    }
    if status.is_none() {
        return Err(StorageError::Conflict(
            "terminal policy lease was lost".into(),
        ));
    }
    sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE terminal_dispatches SET status='ambiguous' WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4 AND step_key=?5 AND status='started'")))
        .bind(claim.tenant_id.as_str()).bind(db_id(claim.instance_id.into_uuid())).bind(claim.transition_version).bind(claim.policy.as_str()).bind(step).execute(&mut *tx).await?;
    Ok(TerminalDispatch::Ambiguous)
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

pub(super) async fn complete_dispatch(
    store: &Store,
    claim: &TerminalClaim,
    step: &str,
    output: Option<&orch8_types::output::BlockOutput>,
) -> Result<bool, StorageError> {
    if output.is_some_and(|value| value.instance_id != claim.instance_id) {
        return Err(StorageError::Constraint(
            "terminal output belongs to another instance".into(),
        ));
    }
    let mut tx = begin(store).await?;
    if !renew_current_on(&mut tx, claim).await? {
        tx.rollback().await?;
        return Ok(false);
    }
    let changed = sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE terminal_dispatches SET status='done' WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4 AND step_key=?5 AND status='started' AND EXISTS(SELECT 1 FROM terminal_intents WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4 AND status='claimed' AND claim_token=?6 AND lease_until > ?7)")))
        .bind(claim.tenant_id.as_str()).bind(db_id(claim.instance_id.into_uuid())).bind(claim.transition_version).bind(claim.policy.as_str()).bind(step).bind(db_id(claim.token)).bind(db_time(Utc::now())).execute(&mut *tx).await?.rows_affected();
    if changed == 0 {
        tx.rollback().await?;
        return Ok(false);
    }
    if let Some(output) = output {
        super::outputs::save_on(&mut tx, output).await?;
    }
    tx.commit().await?;
    Ok(true)
}

pub(super) async fn settle(
    store: &Store,
    claim: &TerminalClaim,
    ambiguous: bool,
    retry: Option<DateTime<Utc>>,
) -> Result<bool, StorageError> {
    let status = if retry.is_some() {
        "pending"
    } else if ambiguous {
        "ambiguous"
    } else {
        "done"
    };
    let changed = sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE terminal_intents SET status=?6,lease_until=?7,claim_token=NULL WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4 AND claim_token=?5 AND status='claimed' AND lease_until > ?8")))
        .bind(claim.tenant_id.as_str()).bind(db_id(claim.instance_id.into_uuid())).bind(claim.transition_version).bind(claim.policy.as_str()).bind(db_id(claim.token)).bind(status).bind(retry.map(db_time)).bind(db_time(Utc::now())).execute(&store.pool).await?.rows_affected();
    Ok(changed > 0)
}

pub(super) async fn mark_webhooks_on(
    tx: &mut Tx,
    id: orch8_types::ids::InstanceId,
) -> Result<(), StorageError> {
    sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE terminal_intents SET status='done',claim_token=NULL,lease_until=NULL WHERE instance_id=?1 AND policy='webhook' AND transition_version=(SELECT MAX(transition_version) FROM terminal_snapshots WHERE instance_id=?1)")))
        .bind(db_id(id.into_uuid())).execute(&mut **tx).await?;
    Ok(())
}

pub(super) async fn enqueue_webhooks(
    store: &Store,
    claim: &TerminalClaim,
    entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
) -> Result<bool, StorageError> {
    if claim.policy != TerminalPolicy::Webhook
        || entries.len() > 256
        || entries
            .iter()
            .any(|entry| entry.instance_id != Some(claim.instance_id.into_uuid()))
    {
        return Err(StorageError::Constraint(
            "invalid terminal webhook policy".into(),
        ));
    }
    let mut tx = begin(store).await?;
    if !renew_current_on(&mut tx, claim).await? {
        tx.rollback().await?;
        return Ok(false);
    }

    let changed=sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE terminal_intents SET status='done',claim_token=NULL,lease_until=NULL WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy='webhook' AND status='claimed' AND claim_token=?4 AND lease_until > ?5")))
        .bind(claim.tenant_id.as_str()).bind(db_id(claim.instance_id.into_uuid())).bind(claim.transition_version).bind(db_id(claim.token)).bind(db_time(Utc::now())).execute(&mut *tx).await?.rows_affected();
    if changed == 0 {
        tx.rollback().await?;
        return Ok(false);
    }
    for entry in entries {
        super::webhook_outbox::park_tx(&mut tx, entry).await?;
    }
    tx.commit().await?;
    Ok(true)
}

pub(super) async fn claim_is_current(
    store: &Store,
    claim: &TerminalClaim,
) -> Result<bool, StorageError> {
    let mut tx = begin(store).await?;
    let current = renew_current_on(&mut tx, claim).await?;
    tx.commit().await?;
    Ok(current)
}

pub(super) const RECOVERABLE_WORK_SQL: &str = "SELECT MIN(due_at) FROM (
    SELECT COALESCE(i.lease_until,?1) AS due_at FROM terminal_intents i
    WHERE i.status IN ('pending','claimed') AND
      (i.policy <> 'cleanup' OR NOT EXISTS(SELECT 1 FROM terminal_intents c
       WHERE c.tenant_id=i.tenant_id AND c.instance_id=i.instance_id
       AND c.transition_version=i.transition_version AND c.policy='compensation'
       AND c.status NOT IN ('done','ambiguous')))
    UNION ALL
    SELECT COALESCE(lease_until,?1) AS due_at FROM worker_report_intents WHERE NOT acked
) work";

async fn renew_current_on(tx: &mut Tx, claim: &TerminalClaim) -> Result<bool, StorageError> {
    // Match native write lock order: continuity namespace/owner before source.
    if !super::step_counter::lock_ownership_on(tx, &claim.tenant_id, claim.instance_id).await? {
        return Ok(false);
    }
    sqlx::query(sqlx::AssertSqlSafe(source_lock_sql()))
        .bind(db_id(claim.instance_id.into_uuid()))
        .bind(claim.tenant_id.as_str())
        .fetch_optional(&mut **tx)
        .await?;
    if !super::step_counter::native_writable_on(tx, &claim.tenant_id, claim.instance_id).await? {
        return Ok(false);
    }
    let now = Utc::now();
    let changed = sqlx::query(sqlx::AssertSqlSafe(renew_sql()))
        .bind(claim.tenant_id.as_str())
        .bind(db_id(claim.instance_id.into_uuid()))
        .bind(claim.transition_version)
        .bind(claim.policy.as_str())
        .bind(db_id(claim.token))
        .bind(db_time(now + chrono::Duration::seconds(45)))
        .bind(db_time(now))
        .bind(claim.snapshot.instance.context.runtime.run_id.as_deref())
        .bind(claim.snapshot.instance.state.to_string())
        .execute(&mut **tx)
        .await?
        .rows_affected();
    Ok(changed > 0)
}

async fn load_callback_evidence(
    tx: &mut Tx,
    snapshot: &mut orch8_types::terminal::TerminalSnapshot,
    generation: i64,
    tree: bool,
) -> Result<(), StorageError> {
    let tenant = snapshot.instance.tenant_id.as_str();
    let id = snapshot.instance.id;
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql("SELECT record FROM (SELECT record,created_at,output_id,ROW_NUMBER() OVER(PARTITION BY block_id ORDER BY created_at DESC,output_id DESC) AS latest FROM terminal_snapshot_outputs WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND (output_ref IS NULL OR output_ref NOT IN ('__in_progress__','__retry__')) AND substr(block_id,1,13)<>'_interceptor:' AND substr(block_id,1,5)<>'_sla:') selected WHERE latest=1 ORDER BY created_at,output_id")))
        .bind(tenant).bind(db_id(id.into_uuid())).bind(generation).fetch_all(&mut **tx).await?;
    snapshot.outputs = rows
        .iter()
        .map(|row| output_value(record_value(row, "record")?))
        .collect::<Result<_, StorageError>>()?;
    if tree {
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql("SELECT record FROM terminal_snapshot_tree WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 ORDER BY node_id")))
            .bind(tenant).bind(db_id(id.into_uuid())).bind(generation).fetch_all(&mut **tx).await?;
        snapshot.tree = rows
            .iter()
            .map(|row| Ok(serde_json::from_value(record_value(row, "record")?)?))
            .collect::<Result<_, StorageError>>()?;
    }
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql("SELECT key,value FROM terminal_snapshot_kv WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3")))
        .bind(tenant).bind(db_id(id.into_uuid())).bind(generation).fetch_all(&mut **tx).await?;
    let mut kv = serde_json::Map::new();
    for row in rows {
        kv.insert(row.try_get("key")?, record_value(&row, "value")?);
    }
    snapshot.kv = serde_json::Value::Object(kv);
    Ok(())
}

pub(super) async fn load_payloads(
    store: &Store,
    claim: &TerminalClaim,
    keys: &[String],
) -> Result<Vec<orch8_types::terminal::TerminalExternalizedPayload>, StorageError> {
    if !matches!(
        claim.policy,
        TerminalPolicy::Compensation | TerminalPolicy::Cleanup
    ) {
        return Ok(Vec::new());
    }
    if !claim.snapshot.evidence_rows {
        return Ok(claim
            .snapshot
            .externalized
            .iter()
            .filter(|p| keys.contains(&p.ref_key))
            .cloned()
            .collect());
    }
    let mut evidence = Vec::new();
    for chunk in keys.chunks(500) {
        let mut query = sqlx::QueryBuilder::<Db>::new(
            "SELECT ref_key,payload,payload_bytes,compression FROM terminal_snapshot_payloads WHERE tenant_id=",
        );
        query
            .push_bind(claim.tenant_id.as_str())
            .push(" AND instance_id=")
            .push_bind(db_id(claim.instance_id.into_uuid()))
            .push(" AND transition_version=")
            .push_bind(claim.transition_version)
            .push(" AND ref_key IN (");
        let mut separated = query.separated(",");
        for key in chunk {
            separated.push_bind(key);
        }
        separated.push_unseparated(")");
        for row in query.build().fetch_all(&store.pool).await? {
            let payload = if row.try_get_raw("payload")?.is_null() {
                serde_json::Value::Null
            } else {
                record_value(&row, "payload")?
            };
            evidence.push(orch8_types::terminal::TerminalExternalizedPayload {
                ref_key: row.try_get("ref_key")?,
                payload,
                payload_hex: None,
                payload_bytes: row.try_get("payload_bytes")?,
                compression: row.try_get("compression")?,
            });
        }
    }
    Ok(evidence)
}

/// Pure archival reconciliation can close an obsolete generation even after
/// native authority moved. Never change outputs, source rows or other leases.
pub(super) async fn reconcile(
    store: &Store,
    claim: &TerminalClaim,
    retry_at: DateTime<Utc>,
) -> Result<bool, StorageError> {
    let now = Utc::now();
    if retry_at <= now || retry_at - now > chrono::Duration::minutes(5) {
        return Err(StorageError::Constraint(
            "invalid terminal reconciliation retry".into(),
        ));
    }
    let mut tx = begin(store).await?;
    // Read stable current ownership in the same owner -> native lock order as
    // dispatch. A transferring current owner is temporary, a former location
    // without current ownership is permanently obsolete for native callbacks.
    let _ = super::step_counter::lock_ownership_on(&mut tx, &claim.tenant_id, claim.instance_id)
        .await?;
    sqlx::query(sqlx::AssertSqlSafe(source_lock_sql()))
        .bind(db_id(claim.instance_id.into_uuid()))
        .bind(claim.tenant_id.as_str())
        .fetch_optional(&mut *tx)
        .await?;
    let recoverable: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(recoverable_generation_sql()))
        .bind(claim.tenant_id.as_str())
        .bind(db_id(claim.instance_id.into_uuid()))
        .bind(claim.snapshot.instance.state.to_string())
        .bind(claim.snapshot.instance.context.runtime.run_id.as_deref())
        .bind(claim.transition_version)
        .fetch_one(&mut *tx)
        .await?;
    let changed = sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE terminal_intents SET status=?6,lease_until=?7,claim_token=NULL WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4 AND claim_token=?5 AND status='claimed' AND lease_until>?8")))
        .bind(claim.tenant_id.as_str()).bind(db_id(claim.instance_id.into_uuid()))
        .bind(claim.transition_version).bind(claim.policy.as_str()).bind(db_id(claim.token))
        .bind(if recoverable { "pending" } else { "ambiguous" }).bind(recoverable.then(|| db_time(retry_at)))
        .bind(db_time(now)).execute(&mut *tx).await?.rows_affected();
    tx.commit().await?;
    Ok(changed > 0)
}
