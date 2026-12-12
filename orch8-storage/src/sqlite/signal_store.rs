//! Native sqlite implementation of `SignalStore`.

use super::SqliteStorage;
use super::helpers::begin_immediate;
use super::helpers::row_to_signal;
use super::helpers::ts;

use super::async_trait;
use super::events;
use chrono::DateTime;
use chrono::Utc;
use orch8_types::error::StorageError;

use orch8_types::event_correlation::WaitStatus;
use orch8_types::ids::InstanceId;
use orch8_types::ids::TenantId;
use orch8_types::instance::InstanceState;
use orch8_types::signal::Signal;
use sqlx::AssertSqlSafe;
use std::collections::HashMap;
use std::collections::HashSet;
use std::str::FromStr;
use uuid::Uuid;

#[async_trait]
impl crate::SignalStore for SqliteStorage {
    async fn list_signal_history_page(
        &self,
        instance: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Signal>, StorageError> {
        let store = self;

        let rows = sqlx::query(
        "SELECT * FROM signal_inbox WHERE instance_id = ?1 AND id > COALESCE(?2, '') ORDER BY id LIMIT ?3",
    )
    .bind(instance.into_uuid().to_string())
    .bind(after.map(|id| id.to_string()))
    .bind(i64::from(limit))
    .fetch_all(&store.pool)
    .await?;
        rows.iter().map(row_to_signal).collect()
    }

    async fn enqueue_signal(&self, signal: &Signal) -> Result<(), StorageError> {
        use super::signals::insert_on;

        let store = self;

        insert_on(&store.pool, signal).await
    }

    async fn enqueue_signal_for_caller(
        &self,
        caller: InstanceId,
        tenant: &TenantId,
        signal: &Signal,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        use super::signals::SIGNAL_INSERT_SQL;
        use super::signals::bind_signal_insert;

        let storage = self;

        let mut tx = begin_immediate(&storage.pool).await?;
        let row: Option<(String, String, Option<String>)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT target.state, caller.state, caller.claimed_at FROM task_instances target JOIN task_instances caller ON caller.id = ?1
         WHERE target.id = ?3 AND {}", super::mobile_execution::coordination_predicate()
    )))
    .bind(caller.to_string())
    .bind(tenant.as_str())
    .bind(signal.instance_id.to_string())
    .fetch_optional(&mut *tx)
    .await?;
        let Some((state, caller_state, claimed_at)) = row else {
            return Err(StorageError::NotFound {
                entity: "task_instance",
                id: signal.instance_id.to_string(),
            });
        };
        if claim_token
            .is_some_and(|token| caller_state != "running" || claimed_at != Some(ts(token)))
        {
            return Ok(false);
        }
        if InstanceState::from_str(&state)
            .map_err(StorageError::Query)?
            .is_terminal()
        {
            return Err(StorageError::TerminalTarget {
                entity: "task_instance".into(),
                id: signal.instance_id.to_string(),
            });
        }
        bind_signal_insert(sqlx::query(SIGNAL_INSERT_SQL), signal)?
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn enqueue_signal_if_active(&self, signal: &Signal) -> Result<(), StorageError> {
        use super::signals::SIGNAL_INSERT_SQL;
        use super::signals::bind_signal_insert;

        let storage = self;

        let mut conn = begin_immediate(&storage.pool).await?;
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT i.state, cut.target_base FROM task_instances i
         LEFT JOIN cloud_migration_signal_cuts cut ON cut.instance_id = i.id WHERE i.id = ?1",
        )
        .bind(signal.instance_id.into_uuid().to_string())
        .fetch_optional(&mut *conn)
        .await?;

        let Some((state_str, signal_target)) = row else {
            return Err(StorageError::NotFound {
                entity: "task_instance",
                id: signal.instance_id.into_uuid().to_string(),
            });
        };

        if let Some(target) = signal_target {
            return Err(StorageError::Conflict(format!(
                "signal intake moved to {target}"
            )));
        }
        let state = InstanceState::from_str(&state_str).map_err(StorageError::Query)?;

        if state.is_terminal() {
            return Err(StorageError::TerminalTarget {
                entity: "task_instance".to_string(),
                id: signal.instance_id.into_uuid().to_string(),
            });
        }

        bind_signal_insert(sqlx::query(SIGNAL_INSERT_SQL), signal)?
            .execute(&mut *conn)
            .await?;
        conn.commit().await?;
        Ok(())
    }

    async fn ingest_event(
        &self,
        envelope: &orch8_types::event_correlation::EventEnvelope,
    ) -> Result<bool, StorageError> {
        let storage = self;
        let e = envelope;

        let result = sqlx::query(
            "INSERT INTO event_inbox
            (id, tenant_id, event_name, producer_event_id, correlation_key, payload, status,
             consumed_by, received_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
         ON CONFLICT(tenant_id, event_name, producer_event_id) DO NOTHING",
        )
        .bind(e.id.to_string())
        .bind(&e.tenant_id)
        .bind(&e.event_name)
        .bind(&e.producer_event_id)
        .bind(&e.correlation_key)
        .bind(serde_json::to_string(&e.payload)?)
        .bind(e.status.as_str())
        .bind(e.consumed_by.map(|u| u.to_string()))
        .bind(ts(e.received_at))
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn get_event(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        use super::events::EVENT_COLUMNS;
        use super::events::row_to_event;

        let storage = self;

        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM event_inbox WHERE id = ?1"
        )))
        .bind(id.to_string())
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref().map(row_to_event).transpose()
    }

    async fn get_event_by_identity(
        &self,
        tenant_id: &str,
        event_name: &str,
        producer_event_id: &str,
    ) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        use super::events::EVENT_COLUMNS;
        use super::events::row_to_event;

        let store = self;

        let row = sqlx::query(AssertSqlSafe(format!("SELECT {EVENT_COLUMNS} FROM event_inbox WHERE tenant_id=?1 AND event_name=?2 AND producer_event_id=?3")))
        .bind(tenant_id).bind(event_name).bind(producer_event_id).fetch_optional(&store.pool).await?;
        row.as_ref().map(row_to_event).transpose()
    }
    async fn list_events(
        &self,
        tenant_id: &str,
        status: Option<orch8_types::event_correlation::EventStatus>,
        limit: u32,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        events::list(self, tenant_id, status, limit, 0).await
    }

    async fn list_events_page(
        &self,
        tenant_id: &str,
        status: Option<orch8_types::event_correlation::EventStatus>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        events::list(self, tenant_id, status, limit, offset).await
    }

    async fn find_pending_events(
        &self,
        tenant_id: &str,
        event_names: &[String],
        correlation_key: &str,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        use super::events::EVENT_COLUMNS;
        use super::events::row_to_event;

        let storage = self;

        if event_names.is_empty() {
            return Ok(Vec::new());
        }
        let mut query = sqlx::QueryBuilder::new(format!(
            "SELECT {EVENT_COLUMNS} FROM event_inbox
         WHERE tenant_id = "
        ));
        query.push_bind(tenant_id);
        query
            .push(" AND correlation_key = ")
            .push_bind(correlation_key);
        query.push(" AND status = 'pending' AND event_name IN (");
        let mut names = query.separated(", ");
        for event_name in event_names {
            names.push_bind(event_name);
        }
        names.push_unseparated(") ORDER BY received_at ASC LIMIT 10000");
        let rows = query.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_event).collect()
    }

    async fn consume_events(
        &self,
        event_ids: &[Uuid],
        instance_id: InstanceId,
    ) -> Result<u64, StorageError> {
        let storage = self;

        let mut consumed = 0u64;
        for id in event_ids {
            let result = sqlx::query(
                "UPDATE event_inbox SET status = 'consumed', consumed_by = ?2
             WHERE id = ?1 AND status = 'pending'",
            )
            .bind(id.to_string())
            .bind(instance_id.into_uuid().to_string())
            .execute(&storage.pool)
            .await?;
            consumed += result.rows_affected();
        }
        Ok(consumed)
    }

    async fn upsert_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
    ) -> Result<(), StorageError> {
        use super::events::upsert_wait_on;

        let storage = self;
        let w = wait;

        let mut conn = storage.pool.acquire().await?;
        upsert_wait_on(&mut conn, w).await
    }

    async fn register_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
    ) -> Result<orch8_types::event_correlation::EventWait, StorageError> {
        use super::events::register_wait_on;

        let store = self;

        let mut tx = super::helpers::begin_immediate(&store.pool).await?;
        let registered = register_wait_on(&mut tx, wait).await?;
        tx.commit().await?;
        Ok(registered)
    }
    async fn match_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        event_id: Option<Uuid>,
        notification: &Signal,
    ) -> Result<Option<crate::EventMatch>, StorageError> {
        use super::events::lock_parent;
        use super::events::locked_wait;
        use super::events::record_candidate;
        use super::events::update_wait_on;

        let store = self;
        let expected = wait;

        if notification.delivered
            || notification.delivered_at.is_some()
            || notification.id != expected.id
            || notification.instance_id.into_uuid() != expected.instance_id
            || notification.signal_type
                != orch8_types::signal::SignalType::Custom(format!(
                    "human_input:{}",
                    expected.block_id
                ))
        {
            return Err(StorageError::Constraint(
                "event notification does not address its registration".into(),
            ));
        }
        let mut tx = super::helpers::begin_immediate(&store.pool).await?;
        let active = lock_parent(&mut tx, expected).await?;
        let Some(mut current) = locked_wait(&mut tx, expected).await? else {
            return Ok(None);
        };
        if current.id != expected.id {
            return Ok(None);
        }
        if current.tenant_id != expected.tenant_id {
            return Err(StorageError::Constraint(
                "event registration belongs to another tenant".into(),
            ));
        }
        if current.status != WaitStatus::Waiting {
            tx.commit().await?;
            return Ok(Some(crate::EventMatch {
                wait: current,
                consumed: false,
            }));
        }
        let read_matches = current.matched_event_ids.clone();
        let consumed = if !current.is_satisfied()
            && let Some(event_id) = event_id
        {
            record_candidate(&mut tx, &mut current, event_id).await?
        } else {
            false
        };
        if current.is_satisfied() {
            current.status = WaitStatus::Satisfied;
        }
        if consumed || current.status == WaitStatus::Satisfied {
            if !update_wait_on(&mut tx, &current, WaitStatus::Waiting, &read_matches).await? {
                return Err(StorageError::Conflict(
                    "locked event registration changed during matching".into(),
                ));
            }
            if current.status == WaitStatus::Satisfied && active {
                super::signals::enqueue_once_on(&mut tx, notification).await?;
            }
        }
        tx.commit().await?;
        Ok(Some(crate::EventMatch {
            wait: current,
            consumed,
        }))
    }

    async fn upsert_event_wait_claimed(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<orch8_types::event_correlation::EventWait>, StorageError> {
        use super::claimed_writes::begin;
        use super::claimed_writes::require_tenant;

        let store = self;

        let instance_id = InstanceId::from_uuid(wait.instance_id);
        let Some(mut tx) = begin(store, instance_id, claim_token).await? else {
            return Ok(None);
        };
        require_tenant(&mut tx, instance_id, &wait.tenant_id).await?;
        let registered = super::events::register_wait_on(&mut tx, wait).await?;
        tx.commit().await?;
        Ok(Some(registered))
    }

    async fn delete_event_waits_for_blocks(
        &self,
        instance_id: InstanceId,
        blocks: &[String],
    ) -> Result<u64, StorageError> {
        use super::events::delete_waits_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
        let deleted = delete_waits_on(&mut tx, instance_id, blocks).await?;
        tx.commit().await?;
        Ok(deleted)
    }
    async fn delete_event_waits_for_blocks_claimed(
        &self,
        instance_id: InstanceId,
        blocks: &[String],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        use super::claimed_writes::begin;

        let store = self;

        let Some(mut tx) = begin(store, instance_id, claim_token).await? else {
            return Ok(None);
        };
        let deleted = super::events::delete_waits_on(&mut tx, instance_id, blocks).await?;
        tx.commit().await?;
        Ok(Some(deleted))
    }
    async fn get_event_wait(
        &self,
        instance_id: InstanceId,
        block_id: &str,
    ) -> Result<Option<orch8_types::event_correlation::EventWait>, StorageError> {
        use super::events::WAIT_COLUMNS;
        use super::events::row_to_wait;

        let storage = self;

        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {WAIT_COLUMNS} FROM event_waits WHERE instance_id = ?1 AND block_id = ?2"
        )))
        .bind(instance_id.into_uuid().to_string())
        .bind(block_id)
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref().map(row_to_wait).transpose()
    }

    async fn find_waiting_event_waits(
        &self,
        tenant_id: &str,
        event_name: &str,
        correlation_key: &str,
    ) -> Result<Vec<orch8_types::event_correlation::EventWait>, StorageError> {
        use super::events::WAIT_COLUMNS;
        use super::events::row_to_wait;

        let storage = self;

        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT {WAIT_COLUMNS} FROM event_waits
         WHERE tenant_id = ?1 AND correlation_key = ?2 AND status = 'waiting'
         ORDER BY created_at ASC"
        )))
        .bind(tenant_id)
        .bind(correlation_key)
        .fetch_all(&storage.pool)
        .await?;
        let mut out = Vec::new();
        for row in &rows {
            let wait = row_to_wait(row)?;
            if wait.listens_for(event_name) {
                out.push(wait);
            }
        }
        Ok(out)
    }

    async fn update_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        expected_status: orch8_types::event_correlation::WaitStatus,
        expected_matched_event_ids: &[Uuid],
    ) -> Result<bool, StorageError> {
        use super::events::update_wait_on;

        let storage = self;
        let w = wait;
        let expected = expected_status;
        let expected_matched = expected_matched_event_ids;

        let mut conn = storage.pool.acquire().await?;
        update_wait_on(&mut conn, w, expected, expected_matched).await
    }

    async fn expire_events_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StorageError> {
        let storage = self;

        let result = sqlx::query(
            "UPDATE event_inbox SET status = 'expired'
         WHERE status = 'pending' AND received_at < ?1",
        )
        .bind(ts(cutoff))
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected())
    }

    async fn get_pending_signals(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<Signal>, StorageError> {
        let storage = self;

        let rows = sqlx::query(
        "SELECT * FROM signal_inbox WHERE instance_id=?1 AND delivered=0 ORDER BY created_at ASC, id ASC",
    )
    .bind(instance_id.into_uuid().to_string())
    .fetch_all(&storage.pool)
    .await?;
        rows.iter().map(row_to_signal).collect()
    }

    async fn get_pending_signals_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<Signal>>, StorageError> {
        use super::signals::SIGNAL_ID_CHUNK_SIZE;

        let storage = self;

        if instance_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut result: HashMap<InstanceId, Vec<Signal>> =
            instance_ids.iter().map(|id| (*id, Vec::new())).collect();
        let mut seen = HashSet::new();
        let unique_ids = instance_ids
            .iter()
            .copied()
            .filter(|id| seen.insert(*id))
            .collect::<Vec<_>>();
        let mut tx = storage.pool.begin().await?;
        for chunk in unique_ids.chunks(SIGNAL_ID_CHUNK_SIZE) {
            let mut qb =
                sqlx::QueryBuilder::new("SELECT * FROM signal_inbox WHERE instance_id IN (");
            let mut separated = qb.separated(",");
            for id in chunk {
                separated.push_bind(id.to_string());
            }
            separated.push_unseparated(") AND delivered=0 ORDER BY created_at ASC, id ASC");
            let rows = qb.build().fetch_all(&mut *tx).await?;
            for row in &rows {
                let signal = row_to_signal(row)?;
                result.entry(signal.instance_id).or_default().push(signal);
            }
        }
        tx.commit().await?;
        Ok(result)
    }

    async fn defer_cancel_signal(
        &self,
        instance_id: InstanceId,
        signal_id: Uuid,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
            "UPDATE signal_inbox SET delivered=1, deferred_cancel=1, delivered_at=?3
         WHERE instance_id=?1 AND id=?2 AND signal_type=?4 AND delivered=0",
        )
        .bind(instance_id.into_uuid().to_string())
        .bind(signal_id.to_string())
        .bind(ts(chrono::Utc::now()))
        .bind(serde_json::to_string(
            &orch8_types::signal::SignalType::Cancel,
        )?)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn has_deferred_cancel(&self, instance_id: InstanceId) -> Result<bool, StorageError> {
        let store = self;

        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM signal_inbox WHERE instance_id=?1 AND deferred_cancel=1)",
        )
        .bind(instance_id.into_uuid().to_string())
        .fetch_one(&store.pool)
        .await?)
    }

    async fn mark_signal_delivered(&self, signal_id: Uuid) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("UPDATE signal_inbox SET delivered=1, delivered_at=?2 WHERE id=?1")
            .bind(signal_id.to_string())
            .bind(ts(chrono::Utc::now()))
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn mark_signal_delivered_claimed(
        &self,
        instance_id: InstanceId,
        signal_id: Uuid,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;

        let store = self;
        let token = claim_token;

        let Some(mut tx) = begin(store, instance_id, token).await? else {
            return Ok(false);
        };
        super::signals::mark_owned_delivered_on(&mut tx, instance_id, signal_id).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn mark_signals_delivered(&self, signal_ids: &[Uuid]) -> Result<(), StorageError> {
        use super::signals::SIGNAL_ID_CHUNK_SIZE;

        let storage = self;

        if signal_ids.is_empty() {
            return Ok(());
        }
        let now = ts(chrono::Utc::now());
        let mut tx = storage.pool.begin().await?;
        for chunk in signal_ids.chunks(SIGNAL_ID_CHUNK_SIZE) {
            let mut qb =
                sqlx::QueryBuilder::new("UPDATE signal_inbox SET delivered=1, delivered_at=");
            qb.push_bind(&now);
            qb.push(" WHERE id IN (");
            let mut separated = qb.separated(",");
            for id in chunk {
                separated.push_bind(id.to_string());
            }
            separated.push_unseparated(")");
            qb.build().execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn get_signalled_instance_ids(
        &self,
        limit: u32,
    ) -> Result<Vec<(InstanceId, InstanceState)>, StorageError> {
        let storage = self;

        let rows: Vec<(String, String)> = sqlx::query_as(
            r#"
        SELECT ti.id, ti.state
        FROM task_instances ti
        INNER JOIN signal_inbox si ON si.instance_id = ti.id
        WHERE si.delivered = 0
          AND (ti.state IN ('paused', 'waiting')
               -- See the Postgres twin: scheduled rows only for control
               -- signals (ENG-R-N1). SQLite stores `signal_type` as its
               -- serde JSON encoding, hence the quoted literals.
               OR (ti.state = 'scheduled' AND si.signal_type IN ('"pause"', '"cancel"')))
        GROUP BY ti.id, ti.state
        ORDER BY MIN(si.created_at) ASC
        LIMIT ?1
        "#,
        )
        .bind(i64::from(limit))
        .fetch_all(&storage.pool)
        .await?;

        rows.into_iter()
            .map(|(id_str, state_str)| {
                let id = Uuid::parse_str(&id_str)
                    .map_err(|e| StorageError::Query(format!("invalid UUID '{id_str}': {e}")))?;
                let state = InstanceState::from_str(&state_str).map_err(StorageError::Query)?;
                Ok((InstanceId::from_uuid(id), state))
            })
            .collect()
    }
}
