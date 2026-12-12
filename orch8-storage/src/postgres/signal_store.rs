//! Native postgres implementation of `SignalStore`.

use super::PostgresStorage;
use super::rows::SignalRow;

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
use std::str::FromStr;
use uuid::Uuid;

#[async_trait]
impl crate::SignalStore for PostgresStorage {
    async fn list_signal_history_page(
        &self,
        instance: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Signal>, StorageError> {
        let store = self;

        let rows = sqlx::query_as::<_, SignalRow>(
            "SELECT id, instance_id, signal_type, payload, delivered, created_at, delivered_at
         FROM signal_inbox WHERE instance_id = $1 AND ($2::uuid IS NULL OR id > $2)
         ORDER BY id LIMIT $3",
        )
        .bind(instance.into_uuid())
        .bind(after)
        .bind(i64::from(limit))
        .fetch_all(&store.pool)
        .await?;
        rows.into_iter().map(SignalRow::into_signal).collect()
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

        let store = self;

        let mut tx = store.pool.begin().await?;
        // Deterministic ordering also permits reciprocal and self signals without
        // locking caller/target rows in opposite orders.
        sqlx::query(
            "SELECT id FROM task_instances WHERE id = $1 OR id = $2 ORDER BY id FOR UPDATE",
        )
        .bind(caller.into_uuid())
        .bind(signal.instance_id.into_uuid())
        .fetch_all(&mut *tx)
        .await?;
        let row: Option<(String, String, Option<chrono::DateTime<chrono::Utc>>)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT target.state, caller.state, caller.claimed_at FROM task_instances target JOIN task_instances caller ON caller.id = $1
         WHERE target.id = $3 AND {}", super::instances::COORDINATION_ALLOWED
    )))
    .bind(caller.into_uuid())
    .bind(tenant.as_str())
    .bind(signal.instance_id.into_uuid())
    .fetch_optional(&mut *tx)
    .await?;
        let Some((state, caller_state, claimed_at)) = row else {
            return Err(StorageError::NotFound {
                entity: "task_instance",
                id: signal.instance_id.to_string(),
            });
        };
        if claim_token.is_some_and(|token| caller_state != "running" || claimed_at != Some(token)) {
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
        let signal_type = signal.signal_type.to_string();
        bind_signal_insert(sqlx::query(SIGNAL_INSERT_SQL), signal, &signal_type)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn enqueue_signal_if_active(&self, signal: &Signal) -> Result<(), StorageError> {
        use super::signals::SIGNAL_INSERT_SQL;
        use super::signals::bind_signal_insert;

        let store = self;

        let mut tx = store.pool.begin().await?;

        let row: Option<(String,)> =
            sqlx::query_as("SELECT state FROM task_instances WHERE id = $1 FOR UPDATE")
                .bind(signal.instance_id.into_uuid())
                .fetch_optional(&mut *tx)
                .await?;

        let Some((state_str,)) = row else {
            let _ = tx.rollback().await;
            return Err(StorageError::NotFound {
                entity: "task_instance",
                id: signal.instance_id.into_uuid().to_string(),
            });
        };

        let state = InstanceState::from_str(&state_str).map_err(StorageError::Query)?;
        if state.is_terminal() {
            let _ = tx.rollback().await;
            return Err(StorageError::TerminalTarget {
                entity: "task_instance".to_string(),
                id: signal.instance_id.into_uuid().to_string(),
            });
        }

        let signal_type_str = signal.signal_type.to_string();
        bind_signal_insert(sqlx::query(SIGNAL_INSERT_SQL), signal, &signal_type_str)
            .execute(&mut *tx)
            .await?;

        tx.commit().await?;
        Ok(())
    }

    async fn ingest_event(
        &self,
        envelope: &orch8_types::event_correlation::EventEnvelope,
    ) -> Result<bool, StorageError> {
        let store = self;
        let e = envelope;

        let result = sqlx::query(
            r"INSERT INTO event_inbox
            (id, tenant_id, event_name, producer_event_id, correlation_key, payload, status,
             consumed_by, received_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
          ON CONFLICT (tenant_id, event_name, producer_event_id) DO NOTHING",
        )
        .bind(e.id)
        .bind(&e.tenant_id)
        .bind(&e.event_name)
        .bind(&e.producer_event_id)
        .bind(&e.correlation_key)
        .bind(&e.payload)
        .bind(e.status.as_str())
        .bind(e.consumed_by)
        .bind(e.received_at)
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn get_event(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        use super::events::EVENT_COLUMNS;
        use super::events::row_to_event;

        let store = self;

        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM event_inbox WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(&store.pool)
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

        let row = sqlx::query(AssertSqlSafe(format!("SELECT {EVENT_COLUMNS} FROM event_inbox WHERE tenant_id=$1 AND event_name=$2 AND producer_event_id=$3")))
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

        let store = self;

        if event_names.is_empty() {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT {EVENT_COLUMNS} FROM event_inbox
         WHERE tenant_id = $1 AND correlation_key = $2 AND status = 'pending'
           AND event_name = ANY($3)
         ORDER BY received_at ASC LIMIT 10000"
        )))
        .bind(tenant_id)
        .bind(correlation_key)
        .bind(event_names)
        .fetch_all(&store.pool)
        .await?;
        rows.iter().map(row_to_event).collect()
    }

    async fn consume_events(
        &self,
        event_ids: &[Uuid],
        instance_id: InstanceId,
    ) -> Result<u64, StorageError> {
        let store = self;

        let result = sqlx::query(
            r"UPDATE event_inbox SET status = 'consumed', consumed_by = $2
          WHERE id = ANY($1) AND status = 'pending'",
        )
        .bind(event_ids)
        .bind(instance_id.into_uuid())
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected())
    }

    async fn upsert_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
    ) -> Result<(), StorageError> {
        use super::events::upsert_wait_on;

        let store = self;
        let w = wait;

        let mut conn = store.pool.acquire().await?;
        upsert_wait_on(&mut conn, w).await
    }

    async fn register_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
    ) -> Result<orch8_types::event_correlation::EventWait, StorageError> {
        use super::events::register_wait_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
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
        let mut tx = store.pool.begin().await?;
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

        let store = self;

        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {WAIT_COLUMNS} FROM event_waits WHERE instance_id = $1 AND block_id = $2"
        )))
        .bind(instance_id.into_uuid())
        .bind(block_id)
        .fetch_optional(&store.pool)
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

        let store = self;

        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT {WAIT_COLUMNS} FROM event_waits
         WHERE tenant_id = $1 AND correlation_key = $2 AND status = 'waiting'
           AND event_names @> to_jsonb($3::text)
         ORDER BY created_at ASC"
        )))
        .bind(tenant_id)
        .bind(correlation_key)
        .bind(event_name)
        .fetch_all(&store.pool)
        .await?;
        rows.iter().map(row_to_wait).collect()
    }

    async fn update_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        expected_status: orch8_types::event_correlation::WaitStatus,
        expected_matched_event_ids: &[Uuid],
    ) -> Result<bool, StorageError> {
        use super::events::update_wait_on;

        let store = self;
        let w = wait;
        let expected = expected_status;
        let expected_matched = expected_matched_event_ids;

        let mut conn = store.pool.acquire().await?;
        update_wait_on(&mut conn, w, expected, expected_matched).await
    }

    async fn expire_events_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StorageError> {
        let store = self;

        // Bounded statements (L4-15): see `webhook_deliveries::delete_before`.
        let mut total = 0;
        loop {
            let expired = sqlx::query(
                "UPDATE event_inbox SET status = 'expired'
             WHERE ctid IN (SELECT ctid FROM event_inbox
                            WHERE status = 'pending' AND received_at < $1 LIMIT $2)",
            )
            .bind(cutoff)
            .bind(super::BULK_STATEMENT_BATCH)
            .execute(&store.pool)
            .await?
            .rows_affected();
            total += expired;
            if expired < super::BULK_STATEMENT_BATCH.unsigned_abs() {
                return Ok(total);
            }
        }
    }

    async fn get_pending_signals(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<Signal>, StorageError> {
        let store = self;

        let rows = sqlx::query_as::<_, SignalRow>(
            r"SELECT id, instance_id, signal_type, payload, delivered, created_at, delivered_at
           FROM signal_inbox WHERE instance_id = $1 AND delivered = FALSE
           ORDER BY created_at ASC, id ASC",
        )
        .bind(instance_id.into_uuid())
        .fetch_all(&store.pool)
        .await?;
        rows.into_iter().map(SignalRow::into_signal).collect()
    }

    async fn get_pending_signals_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<Signal>>, StorageError> {
        let store = self;

        if instance_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let uuids: Vec<Uuid> = instance_ids.iter().map(|id| id.into_uuid()).collect();
        let rows = sqlx::query_as::<_, SignalRow>(
            r"SELECT id, instance_id, signal_type, payload, delivered, created_at, delivered_at
           FROM signal_inbox WHERE instance_id = ANY($1) AND delivered = FALSE
           ORDER BY created_at ASC, id ASC",
        )
        .bind(&uuids)
        .fetch_all(&store.pool)
        .await?;

        let mut map: std::collections::HashMap<InstanceId, Vec<Signal>> =
            std::collections::HashMap::new();
        for row in rows {
            let signal = row.into_signal()?;
            map.entry(signal.instance_id).or_default().push(signal);
        }
        Ok(map)
    }

    async fn defer_cancel_signal(
        &self,
        instance_id: InstanceId,
        signal_id: Uuid,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
            "UPDATE signal_inbox SET delivered=TRUE, deferred_cancel=TRUE, delivered_at=NOW()
         WHERE instance_id=$1 AND id=$2 AND signal_type='cancel' AND delivered=FALSE",
        )
        .bind(instance_id.into_uuid())
        .bind(signal_id)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn has_deferred_cancel(&self, instance_id: InstanceId) -> Result<bool, StorageError> {
        let store = self;

        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM signal_inbox WHERE instance_id=$1 AND deferred_cancel)",
        )
        .bind(instance_id.into_uuid())
        .fetch_one(&store.pool)
        .await?)
    }

    async fn mark_signal_delivered(&self, signal_id: Uuid) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("UPDATE signal_inbox SET delivered = TRUE, delivered_at = NOW() WHERE id = $1")
            .bind(signal_id)
            .execute(&store.pool)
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
        let store = self;

        if signal_ids.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "UPDATE signal_inbox SET delivered = TRUE, delivered_at = NOW() WHERE id = ANY($1)",
        )
        .bind(signal_ids)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn get_signalled_instance_ids(
        &self,
        limit: u32,
    ) -> Result<Vec<(InstanceId, InstanceState)>, StorageError> {
        let store = self;

        let rows: Vec<(Uuid, String)> = sqlx::query_as(
            r"
        SELECT ti.id, ti.state
        FROM task_instances ti
        INNER JOIN signal_inbox si ON si.instance_id = ti.id
        WHERE si.delivered = FALSE
          AND (ti.state IN ('paused', 'waiting')
               -- Scheduled instances are only woken early for control
               -- signals; anything else waits for the natural claim, so a
               -- parked instance with an early human_input signal does not
               -- hog the sweep batch (ENG-R-N1).
               OR (ti.state = 'scheduled' AND si.signal_type IN ('pause', 'cancel')))
        GROUP BY ti.id, ti.state
        ORDER BY MIN(si.created_at) ASC
        LIMIT $1
        ",
        )
        .bind(i64::from(limit))
        .fetch_all(&store.pool)
        .await?;

        rows.into_iter()
            .map(|(id, state_str)| {
                let state = InstanceState::from_str(&state_str).map_err(StorageError::Query)?;
                Ok((InstanceId::from_uuid(id), state))
            })
            .collect()
    }
}
