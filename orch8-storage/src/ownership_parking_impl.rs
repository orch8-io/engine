// Shared two-backend transaction algorithm; adapters provide native locking/codecs.
use crate::ownership_parking::OwnershipPark;
use chrono::Utc;
use orch8_types::{audit::AuditLogEntry, continuity::ContinuityExecution, error::StorageError};

pub(super) async fn park(store: &Store, command: &OwnershipPark) -> Result<bool, StorageError> {
    let Some((state, next_fire)) = command.destination() else {
        return Ok(false);
    };
    let mut tx = begin(store).await?;
    let outcome=async {
        let owners=lock_owners(&mut tx,command).await?;
        let mut observed=None;
        for (id,record,epoch,runtime,owner_state) in owners {
            let owner:ContinuityExecution=serde_json::from_value(open_json(record)?)?;
            if owner.tenant_id!=command.tenant_id || db_id(owner.continuity_id.into_uuid())!=id
                || i64::try_from(owner.epoch.get()).ok()!=Some(epoch)
                || db_id(owner.owner_runtime_id.into_uuid())!=runtime
                || serde_json::to_value(owner.state)?.as_str()!=Some(owner_state.as_str())
            {return Ok(false)}
            // Current physical ownership outranks an unchanged historical
            // observation. A newly enrolled namespace needs its own command;
            // the old owner can no longer derive this instance's parked state.
            if owner.current_instance_id==command.instance_id
                && owner.continuity_id!=command.observed_owner.continuity_id
            {return Ok(false)}
            if owner.continuity_id==command.observed_owner.continuity_id {observed=Some(owner);}
        }
        let Some(owner)=observed else {return Ok(false)};
        if owner!=command.observed_owner {return Ok(false)}
        if owner.current_instance_id!=command.instance_id {
            let belongs:bool=sqlx::query_scalar(sqlx::AssertSqlSafe(sql(
                "SELECT EXISTS(SELECT 1 FROM continuity_locations WHERE tenant_id=?1 AND continuity_id=?2 AND instance_id=?3)
                 OR EXISTS(SELECT 1 FROM capsule_effect_imports WHERE tenant_id=?1 AND continuity_id=?2 AND instance_id=?3)")))
                .bind(command.tenant_id.as_str()).bind(db_id(owner.continuity_id.into_uuid())).bind(db_id(command.instance_id.into_uuid()))
                .fetch_one(&mut *tx).await?;
            if !belongs {return Ok(false)}
        }
        let native:Option<DbId>=sqlx::query_scalar(sqlx::AssertSqlSafe(native_lock_sql()))
            .bind(db_id(command.instance_id.into_uuid())).bind(command.tenant_id.as_str()).fetch_optional(&mut *tx).await?;
        if native.is_none() || !native_writable(&mut tx,command).await? {return Ok(false)}
        let now=Utc::now();
        if next_fire.is_some_and(|deadline| deadline <= now) {return Ok(false)}
        let changed=sqlx::query(sqlx::AssertSqlSafe(park_sql()))
            .bind(db_id(command.instance_id.into_uuid())).bind(command.tenant_id.as_str()).bind(db_time(command.claim_token))
            .bind(command.run_id.as_deref()).bind(state.to_string()).bind(next_fire.map(db_time)).bind(db_time(now))
            .execute(&mut *tx).await?.rows_affected();
        if changed!=1 {return Ok(false)}
        // The state UPDATE's compatibility bridge emits routing-only typed
        // StateChanged in this same transaction. Application context is untouched.
        super::deadlines::clear_on(&mut tx,command.instance_id).await?;
        super::audit::append_on(&mut tx,&AuditLogEntry{
            id:uuid::Uuid::now_v7(),instance_id:command.instance_id,tenant_id:command.tenant_id.clone(),
            event_type:"state_transition".into(),from_state:Some("running".into()),to_state:Some(state.to_string()),block_id:None,
            details:serde_json::json!({"source":"ownership_parking","continuity_id":owner.continuity_id,"epoch":owner.epoch}),created_at:now,
        }).await?;
        Ok(true)
    }.await;
    match outcome {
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
