//! Narrow atomic source halt after an acknowledged local-to-cloud transfer.
use super::{SqliteStorage, helpers};
use chrono::{DateTime, Utc};
use orch8_types::{
    continuity::{ContinuityExecution, ContinuityLocation, OwnershipState},
    error::StorageError,
    instance::{InstanceState, TaskInstance},
    instance_tx::{InstanceEvent, InstanceEventKind},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection};
use std::fmt::Write as _;
use uuid::Uuid;

struct Finalize<'a> {
    source: &'a TaskInstance,
    fenced: &'a ContinuityExecution,
    committed: &'a ContinuityExecution,
    migration: &'a str,
    target: &'a str,
    operation: Uuid,
    fingerprint: String,
}

impl SqliteStorage {
    /// Commit only the exact exported source and acknowledged migration scope.
    /// Ownership, source pause, metadata, routing event and receipt commit
    /// together. This does not grant generic writes to nonlocal instances.
    pub async fn finalize_cloud_migration_source(
        &self,
        exported: &TaskInstance,
        fenced: &ContinuityExecution,
        committed: &ContinuityExecution,
        migration_id: &str,
        target: &str,
    ) -> Result<bool, StorageError> {
        let command = Finalize::new(exported, fenced, committed, migration_id, target)?;
        let mut tx = helpers::begin_immediate(&self.pool).await?;
        match finalize_on(&mut tx, &command).await {
            Ok(true) => {
                tx.commit().await?;
                Ok(true)
            }
            result => {
                tx.rollback().await?;
                result
            }
        }
    }
}

impl<'a> Finalize<'a> {
    fn new(
        source: &'a TaskInstance,
        fenced: &'a ContinuityExecution,
        committed: &'a ContinuityExecution,
        migration: &'a str,
        target: &'a str,
    ) -> Result<Self, StorageError> {
        if migration.is_empty()
            || target.is_empty()
            || !matches!(
                source.state,
                InstanceState::Scheduled | InstanceState::Waiting | InstanceState::Paused
            )
            || source.tenant_id != fenced.tenant_id
            || source.tenant_id != committed.tenant_id
            || source.id != fenced.current_instance_id
            || source.id != committed.current_instance_id
            || fenced.continuity_id != committed.continuity_id
            || fenced.state != OwnershipState::Transferring
            || committed.state != OwnershipState::Transferring
            || fenced.epoch.checked_next().ok() != Some(committed.epoch)
        {
            return Err(StorageError::Constraint(
                "invalid cloud migration source finalization scope".into(),
            ));
        }
        let identity = serde_json::to_vec(&("cloud-source-finalize.v1", migration, source.id))?;
        let digest = Sha256::digest(identity);
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest[..16]);
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let digest = Sha256::digest(serde_json::to_vec(&json!({
            "domain":"cloud-source-finalize.v1", "migration":migration,"target":target,
            "id":source.id,"tenant":source.tenant_id,"sequence":source.sequence_id,"namespace":source.namespace,
            "state":source.state,"updated_at":source.updated_at,"claim":source.claimed_at,
            "run":source.context.runtime.run_id,"metadata":source.metadata,"fenced":fenced,
            "committed":{"tenant":committed.tenant_id,"id":committed.continuity_id,"instance":committed.current_instance_id,
                "epoch":committed.epoch,"runtime":committed.owner_runtime_id,"state":committed.state}
        }))?);
        let mut fingerprint = String::with_capacity(64);
        for byte in digest {
            let _ = write!(&mut fingerprint, "{byte:02x}");
        }
        Ok(Self {
            source,
            fenced,
            committed,
            migration,
            target,
            operation: Uuid::from_bytes(bytes),
            fingerprint,
        })
    }
}

struct Source {
    state: String,
    run: Option<String>,
    claim: Option<DateTime<Utc>>,
    updated: DateTime<Utc>,
    metadata: Value,
    sequence: String,
    namespace: String,
    next_fire: Option<String>,
}
impl Source {
    fn identity_matches(&self, command: &Finalize<'_>) -> bool {
        self.sequence == command.source.sequence_id.to_string()
            && self.namespace == command.source.namespace.as_str()
            && self.run == command.source.context.runtime.run_id
            && self.claim == command.source.claimed_at
    }
    fn exported_matches(&self, command: &Finalize<'_>) -> bool {
        self.identity_matches(command)
            && self.state == command.source.state.to_string()
            && self.updated == command.source.updated_at
            && self.metadata == command.source.metadata
            && self.metadata["orch8_migration"]["id"] == command.migration
            && self.metadata["orch8_migration"]["phase"] == "fenced"
    }
    fn replay_matches(&self, command: &Finalize<'_>, receipt: &Value) -> bool {
        self.identity_matches(command)
            && self.state == "paused"
            && self.next_fire.is_none()
            && receipt["finalized_at"] == json!(self.updated)
            && self.metadata["orch8_migration"]["id"] == command.migration
            && self.metadata["orch8_migration"]["phase"] == "committed"
            && self.metadata["orch8_migration"]["target"] == command.target
            && self.metadata["orch8_migration"]["signal_target"] == command.target
            && self.metadata["orch8_migration"]["target_epoch"] == command.committed.epoch.get()
    }
}

async fn source_on(
    conn: &mut SqliteConnection,
    command: &Finalize<'_>,
) -> Result<Option<Source>, StorageError> {
    let query = format!("SELECT state,json_extract(context,'$.runtime.run_id') AS run_id,claimed_at,updated_at,metadata,sequence_id,namespace,next_fire_at FROM task_instances
        WHERE id=?1 AND tenant_id=?2 AND {allowed}
        AND NOT EXISTS(SELECT 1 FROM readonly_instance_history h WHERE h.instance_id=task_instances.id)
        AND NOT EXISTS(SELECT 1 FROM delegation_proxy_instances p WHERE p.instance_id=task_instances.id)
        AND NOT EXISTS(SELECT 1 FROM capsule_effect_imports p WHERE p.instance_id=task_instances.id AND (p.tenant_id<>?2 OR p.continuity_id<>?3))", allowed=super::mobile_execution::ALLOWED);
    let row = sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(command.source.id.to_string())
        .bind(command.source.tenant_id.as_str())
        .bind(command.fenced.continuity_id.to_string())
        .fetch_optional(conn)
        .await?;
    row.map(|row| {
        Ok(Source {
            state: row.try_get("state")?,
            run: row.try_get("run_id")?,
            claim: helpers::parse_ts_opt(row.try_get("claimed_at")?)?,
            updated: helpers::parse_ts(row.try_get::<&str, _>("updated_at")?)?,
            metadata: serde_json::from_str(row.try_get::<&str, _>("metadata")?)?,
            sequence: row.try_get("sequence_id")?,
            namespace: row.try_get("namespace")?,
            next_fire: row.try_get("next_fire_at")?,
        })
    })
    .transpose()
}

fn same_authority(a: &ContinuityExecution, b: &ContinuityExecution) -> bool {
    a.tenant_id == b.tenant_id
        && a.continuity_id == b.continuity_id
        && a.current_instance_id == b.current_instance_id
        && a.epoch == b.epoch
        && a.owner_runtime_id == b.owner_runtime_id
        && a.state == b.state
}

async fn finalize_on(
    conn: &mut SqliteConnection,
    command: &Finalize<'_>,
) -> Result<bool, StorageError> {
    let Some(source) = source_on(conn, command).await? else {
        return Ok(false);
    };
    let owner: Option<(String, i64, String, String)> = sqlx::query_as(
        "SELECT record,epoch,owner_runtime_id,state FROM continuity_executions WHERE tenant_id=?1 AND continuity_id=?2",
    )
    .bind(command.source.tenant_id.as_str())
    .bind(command.fenced.continuity_id.to_string())
    .fetch_optional(&mut *conn)
    .await?;
    let Some((record, epoch, runtime, state)) = owner else {
        return Ok(false);
    };
    let owner: ContinuityExecution = serde_json::from_str(&record)?;
    if i64::try_from(owner.epoch.get()).ok() != Some(epoch)
        || owner.owner_runtime_id.to_string() != runtime
        || serde_json::to_value(owner.state)?.as_str() != Some(state.as_str())
    {
        return Ok(false);
    }
    let closed:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM cloud_migration_signal_cuts WHERE instance_id=?1 AND migration_id=?2 AND target_base=?3)")
        .bind(command.source.id.to_string()).bind(command.migration).bind(command.target).fetch_one(&mut *conn).await?;
    if !closed {
        return Ok(false);
    }
    let receipt:Option<(String,String)>=sqlx::query_as("SELECT fingerprint,result FROM instance_tx_receipts WHERE tenant_id=?1 AND instance_id=?2 AND operation_id=?3")
        .bind(command.source.tenant_id.as_str()).bind(command.source.id.to_string()).bind(command.operation.to_string()).fetch_optional(&mut *conn).await?;
    if let Some((fingerprint, receipt)) = receipt {
        if fingerprint != command.fingerprint {
            return Ok(false);
        }
        return Ok(same_authority(&owner, command.committed)
            && source.replay_matches(command, &serde_json::from_str(&receipt)?));
    }
    if owner != *command.fenced || !source.exported_matches(command) {
        return Ok(false);
    }
    update_owner(conn, command).await?;
    let now = Utc::now();
    sqlx::query("INSERT INTO instance_tx_active(instance_id) VALUES(?1)")
        .bind(command.source.id.to_string())
        .execute(&mut *conn)
        .await?;
    let metadata = json!({"id":command.migration,"phase":"committed","target":command.target,"signal_target":command.target,"target_epoch":command.committed.epoch.get(),"at":now});
    sqlx::query("UPDATE task_instances SET state='paused',next_fire_at=NULL,updated_at=?1,metadata=json_set(metadata,'$.orch8_migration',json(?2)) WHERE id=?3 AND tenant_id=?4")
        .bind(helpers::ts(now)).bind(metadata.to_string()).bind(command.source.id.to_string()).bind(command.source.tenant_id.as_str()).execute(&mut *conn).await?;
    record_commit(conn, command, now).await?;
    sqlx::query("DELETE FROM instance_tx_active WHERE instance_id=?1")
        .bind(command.source.id.to_string())
        .execute(conn)
        .await?;
    Ok(true)
}

async fn update_owner(
    conn: &mut SqliteConnection,
    command: &Finalize<'_>,
) -> Result<(), StorageError> {
    let next = command.committed;
    let epoch = i64::try_from(next.epoch.get())
        .map_err(|_| StorageError::Constraint("migration epoch exceeds SQLite INTEGER".into()))?;
    sqlx::query("UPDATE continuity_executions SET epoch=?1,owner_runtime_id=?2,state='transferring',record=?3,updated_at=?4 WHERE tenant_id=?5 AND continuity_id=?6")
        .bind(epoch).bind(next.owner_runtime_id.to_string()).bind(serde_json::to_string(next)?).bind(helpers::ts(next.updated_at))
        .bind(next.tenant_id.as_str()).bind(next.continuity_id.to_string()).execute(&mut *conn).await?;
    let location = ContinuityLocation {
        continuity_id: next.continuity_id,
        tenant_id: next.tenant_id.clone(),
        epoch: next.epoch,
        runtime_id: next.owner_runtime_id,
        instance_id: next.current_instance_id,
        handoff_id: None,
        entered_at: next.updated_at,
    };
    sqlx::query("INSERT INTO continuity_locations(tenant_id,continuity_id,epoch,runtime_id,instance_id,handoff_id,record,entered_at) VALUES(?1,?2,?3,?4,?5,NULL,?6,?7)")
        .bind(next.tenant_id.as_str()).bind(next.continuity_id.to_string()).bind(epoch).bind(next.owner_runtime_id.to_string())
        .bind(next.current_instance_id.to_string()).bind(serde_json::to_string(&location)?).bind(helpers::ts(next.updated_at)).execute(conn).await?;
    Ok(())
}

async fn record_commit(
    conn: &mut SqliteConnection,
    command: &Finalize<'_>,
    now: DateTime<Utc>,
) -> Result<(), StorageError> {
    let version: i64 =
        sqlx::query_scalar("SELECT mutation_version FROM task_instances WHERE id=?1")
            .bind(command.source.id.to_string())
            .fetch_one(&mut *conn)
            .await?;
    let sequence:i64=sqlx::query_scalar("INSERT INTO instance_tx_heads(instance_id,version,sequence) VALUES(?1,?2,1) ON CONFLICT(instance_id) DO UPDATE SET version=excluded.version,sequence=instance_tx_heads.sequence+1 RETURNING sequence")
        .bind(command.source.id.to_string()).bind(version).fetch_one(&mut *conn).await?;
    let event = InstanceEvent {
        tenant_id: command.source.tenant_id.clone(),
        instance_id: command.source.id,
        sequence: u64::try_from(sequence)
            .map_err(|_| StorageError::Constraint("invalid migration event sequence".into()))?,
        schema_version: 1,
        operation_id: command.operation,
        kind: InstanceEventKind::StateChanged,
        created_at: now,
        payload: json!({"source":"cloud_migration","from":command.source.state,"to":"paused"}),
    };
    sqlx::query("INSERT INTO instance_events(tenant_id,instance_id,sequence,operation_id,record) VALUES(?1,?2,?3,?4,?5)")
        .bind(command.source.tenant_id.as_str()).bind(command.source.id.to_string()).bind(sequence).bind(command.operation.to_string()).bind(serde_json::to_string(&event)?).execute(&mut *conn).await?;
    let receipt = json!({"version":version,"last_sequence":sequence,"outputs_deleted":0,"replayed":false,"finalized_at":now});
    sqlx::query("INSERT INTO instance_tx_receipts(tenant_id,instance_id,operation_id,fingerprint,result) VALUES(?1,?2,?3,?4,?5)")
        .bind(command.source.tenant_id.as_str()).bind(command.source.id.to_string()).bind(command.operation.to_string()).bind(&command.fingerprint).bind(receipt.to_string()).execute(conn).await?;
    Ok(())
}
