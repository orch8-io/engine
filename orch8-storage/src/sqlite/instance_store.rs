//! Native sqlite implementation of `InstanceStore`.

use super::SqliteStorage;
use super::helpers::apply_filter_sql;
use super::helpers::begin_immediate;
use super::helpers::row_to_instance;
use super::helpers::ts;

use super::ExecutionNode;
use super::Uuid;
use super::async_trait;
use super::await_records;
use super::externalized;
use super::helpers;
use super::instance_tx;

use super::mobile_execution;
use super::release_activation;
use super::restore;
use super::terminal;

use chrono::DateTime;
use chrono::Utc;

use orch8_types::deadline::DeadlineCursor;

use orch8_types::deadline::DueDeadline;
use orch8_types::error::StorageError;
use orch8_types::filter::InstanceFilter;
use orch8_types::filter::Pagination;
use orch8_types::ids::BlockId;
use orch8_types::ids::InstanceId;
use orch8_types::ids::SequenceId;
use orch8_types::ids::TenantId;
use orch8_types::instance::InstanceState;
use orch8_types::instance::TaskInstance;

use sqlx::Row;
use std::collections::HashMap;
use std::time::Duration;

#[async_trait]
impl crate::InstanceStore for SqliteStorage {
    async fn next_scheduler_deadline(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        let next: Option<String> = sqlx::query_scalar("SELECT deadline_at FROM task_instances WHERE state='waiting' AND deadline_at>?1 ORDER BY deadline_at,id LIMIT 1")
            .bind(helpers::ts(now)).fetch_optional(&self.pool).await?;
        next.as_deref().map(helpers::parse_ts).transpose()
    }

    async fn require_release_activation(&self) -> Result<(), StorageError> {
        release_activation::require(self).await
    }
    async fn activate_release(&self) -> Result<(), StorageError> {
        release_activation::activate(self).await
    }

    async fn get_current_await(
        &self,
        tenant: &TenantId,
        instance: InstanceId,
        block: &BlockId,
    ) -> Result<Option<orch8_types::await_record::AwaitRecord>, StorageError> {
        await_records::current(self, tenant, instance, block).await
    }

    async fn apply_encoded_instance_tx(
        &self,
        command: &orch8_types::instance_tx::InstanceTx,
        fingerprint: &str,
    ) -> Result<orch8_types::instance_tx::InstanceTxResult, StorageError> {
        instance_tx::apply(self, command, fingerprint).await
    }
    async fn list_instance_events(
        &self,
        tenant: &TenantId,
        id: InstanceId,
        after: u64,
        limit: u32,
    ) -> Result<Vec<orch8_types::instance_tx::InstanceEvent>, StorageError> {
        instance_tx::events(self, tenant, id, after, limit).await
    }
    // === Task Instances ===

    async fn restore_instance_snapshot(
        &self,
        snapshot: &crate::restore::InstanceSnapshot,
    ) -> Result<bool, StorageError> {
        restore::restore(self, snapshot, &crate::restore::InstanceHistory::default()).await
    }
    async fn restore_instance_snapshot_with_history(
        &self,
        snapshot: &crate::restore::InstanceSnapshot,
        history: &crate::restore::InstanceHistory,
    ) -> Result<bool, StorageError> {
        restore::restore(self, snapshot, history).await
    }

    async fn read_only_history_migration(
        &self,
        instance: InstanceId,
    ) -> Result<Option<Uuid>, StorageError> {
        let id: Option<String> = sqlx::query_scalar(
            "SELECT migration_id FROM readonly_instance_history WHERE instance_id=?",
        )
        .bind(instance.to_string())
        .fetch_optional(&self.pool)
        .await?;
        id.map(|id| {
            Uuid::parse_str(&id)
                .map_err(|_| StorageError::Constraint("invalid migration identity".into()))
        })
        .transpose()
    }

    #[tracing::instrument(name = "create", target = "orch8_storage::sqlite::instances", skip(self, i), fields(instance_id = %i.id, tenant = %i.tenant_id))]
    async fn create_instance(&self, i: &TaskInstance) -> Result<(), StorageError> {
        use super::instances::INSTANCE_INSERT_SQL;
        use super::instances::bind_instance_insert;
        let storage = self;

        bind_instance_insert(sqlx::query(INSTANCE_INSERT_SQL), i)?
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn create_child_instance_claimed(
        &self,
        parent_id: InstanceId,
        child: &TaskInstance,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;
        use super::claimed_writes::same_child_scope;

        let store = self;
        let token = claim_token;

        if child.parent_instance_id != Some(parent_id) || child.id == parent_id {
            return Ok(false);
        }
        let Some(mut tx) = begin(store, parent_id, token).await? else {
            return Ok(false);
        };
        if !same_child_scope(&mut tx, parent_id, child).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        super::instances::bind_instance_insert(
            sqlx::query(super::instances::INSTANCE_INSERT_SQL),
            child,
        )?
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn adopt_child_instance_claimed(
        &self,
        parent_id: InstanceId,
        child_id: InstanceId,
        expected_activation: &str,
        activation: &str,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<crate::ChildAdoption>, StorageError> {
        use super::claimed_writes::begin;
        use super::claimed_writes::same_child_scope;
        use orch8_types::instance::InstanceState;

        let store = self;
        let token = claim_token;

        let Some(mut tx) = begin(store, parent_id, token).await? else {
            return Ok(None);
        };
        let Some(child) = super::instances::get_on(&mut tx, child_id).await? else {
            tx.rollback().await?;
            return Ok(Some(crate::ChildAdoption::Ineligible));
        };
        if child.state == InstanceState::Cancelled
            || child.metadata.get("_superseded").is_some()
            || !same_child_scope(&mut tx, parent_id, &child).await?
        {
            tx.rollback().await?;
            return Ok(Some(crate::ChildAdoption::Ineligible));
        }
        let current_activation = child
            .metadata
            .get("_parent_activation")
            .and_then(serde_json::Value::as_str);
        // A retry of a committed old -> new request must not reset the child's
        // run a second time, even if it has since run and failed again.
        if current_activation == Some(activation) && expected_activation != activation {
            tx.commit().await?;
            return Ok(Some(crate::ChildAdoption::Adopted(Box::new(child))));
        }
        if current_activation != Some(expected_activation) {
            tx.rollback().await?;
            return Ok(Some(crate::ChildAdoption::Ineligible));
        }
        super::instances::merge_metadata_on(
            &mut tx,
            child_id,
            &serde_json::json!({"_parent_activation": activation}),
        )
        .await?;
        if child.state == InstanceState::Failed {
            super::execution_tree::delete_tree_on(&mut tx, child_id).await?;
            super::outputs::delete_sentinels_for_instance_on(&mut tx, child_id).await?;
            super::instances::reset_instance_run_on(
                &mut tx,
                child_id,
                &uuid::Uuid::now_v7().to_string(),
            )
            .await?;
            if !super::instances::conditional_update_state_on(
                &mut tx,
                child_id,
                InstanceState::Failed,
                InstanceState::Scheduled,
                Some(Utc::now()),
            )
            .await?
            {
                tx.rollback().await?;
                return Ok(Some(crate::ChildAdoption::Ineligible));
            }
        }
        let adopted = super::instances::get_on(&mut tx, child_id)
            .await?
            .ok_or_else(|| {
                StorageError::Query(
                    "adopted child disappeared inside its locked transaction".into(),
                )
            })?;
        tx.commit().await?;
        Ok(Some(crate::ChildAdoption::Adopted(Box::new(adopted))))
    }

    async fn create_instance_admitted(
        &self,
        instance: &TaskInstance,
        max_active_instances: u64,
    ) -> Result<(), StorageError> {
        use super::instances::INSTANCE_INSERT_SQL;
        use super::instances::bind_instance_insert;

        let storage = self;
        let max_active = max_active_instances;

        let mut connection = super::helpers::begin_immediate(&storage.pool).await?;
        let result = async {
        let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM task_instances WHERE tenant_id=? AND state IN ('scheduled','running','waiting','paused')")
            .bind(instance.tenant_id.as_str())
            .fetch_one(&mut *connection)
            .await?;
        if u64::try_from(active).unwrap_or(u64::MAX) >= max_active {
            return Err(StorageError::QuotaExceeded(
                "active-instance entitlement exhausted".into(),
            ));
        }
        bind_instance_insert(sqlx::query(INSTANCE_INSERT_SQL), instance)?
            .execute(&mut *connection)
            .await?;
        Ok(())
    }
    .await;
        match result {
            Ok(()) => {
                connection.commit().await?;
                Ok(())
            }
            Err(error) => {
                let _ = connection.rollback().await;
                Err(error)
            }
        }
    }

    async fn create_instances_batch(
        &self,
        instances: &[TaskInstance],
    ) -> Result<u64, StorageError> {
        let storage = self;

        if instances.is_empty() {
            return Ok(0);
        }

        let mut tx = storage.pool.begin().await?;
        let mut total_affected: u64 = 0;

        for chunk in instances.chunks(500) {
            // Pre-serialize JSON fields outside the QueryBuilder closure so
            // serialization errors propagate instead of being silently defaulted.
            let rows: Vec<_> = chunk
                .iter()
                .map(|i| {
                    Ok::<_, StorageError>({
                        let metadata = serde_json::to_string(&i.metadata)?;
                        let context = serde_json::to_string(&i.context)?;
                        let budget = i.budget.as_ref().map(serde_json::to_string).transpose()?;
                        (metadata, context, budget)
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;

            let mut qb = sqlx::QueryBuilder::new(
                "INSERT INTO task_instances (id,sequence_id,tenant_id,namespace,state,next_fire_at,priority,timezone,metadata,context,concurrency_key,max_concurrency,idempotency_key,session_id,parent_instance_id,budget,created_at,updated_at,sub_tenant,claimed_at) ",
            );
            qb.push_values(
                chunk.iter().zip(rows.iter()),
                |mut b, (i, (metadata, context, budget))| {
                    b.push_bind(i.id.into_uuid().to_string())
                        .push_bind(i.sequence_id.into_uuid().to_string())
                        .push_bind(i.tenant_id.as_str())
                        .push_bind(i.namespace.as_str())
                        .push_bind(i.state.to_string())
                        .push_bind(i.next_fire_at.map(ts))
                        .push_bind(i.priority as i16)
                        .push_bind(&i.timezone)
                        .push_bind(metadata)
                        .push_bind(context)
                        .push_bind(&i.concurrency_key)
                        .push_bind(i.max_concurrency.map(i64::from))
                        .push_bind(&i.idempotency_key)
                        .push_bind(i.session_id.map(|u| u.to_string()))
                        .push_bind(i.parent_instance_id.map(|u| u.into_uuid().to_string()))
                        .push_bind(budget.as_ref())
                        .push_bind(ts(i.created_at))
                        .push_bind(ts(i.updated_at))
                        .push_bind(i.sub_tenant.as_deref())
                        .push_bind(
                            matches!(i.state, InstanceState::Running | InstanceState::Waiting)
                                .then_some(ts(i.updated_at)),
                        );
                },
            );
            let result = qb.build().execute(&mut *tx).await?;
            total_affected += result.rows_affected();
        }

        tx.commit().await?;
        Ok(total_affected)
    }

    async fn create_instances_batch_admitted(
        &self,
        instances: &[TaskInstance],
        limits: &std::collections::HashMap<TenantId, u64>,
    ) -> Result<u64, StorageError> {
        use super::instances::INSTANCE_INSERT_SQL;
        use super::instances::bind_instance_insert;

        let storage = self;

        if instances.is_empty() {
            return Ok(0);
        }
        let mut connection = super::helpers::begin_immediate(&storage.pool).await?;
        let result = async {
        let mut requested = HashMap::<TenantId, u64>::new();
        for instance in instances {
            *requested.entry(instance.tenant_id.clone()).or_default() += 1;
        }
        for (tenant, requested) in requested {
            let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM task_instances WHERE tenant_id=? AND state IN ('scheduled','running','waiting','paused')")
                .bind(tenant.as_str())
                .fetch_one(&mut *connection)
                .await?;
            let limit = limits.get(&tenant).copied().unwrap_or(0);
            if u64::try_from(active)
                .unwrap_or(u64::MAX)
                .saturating_add(requested)
                > limit
            {
                return Err(StorageError::QuotaExceeded(
                    "active-instance entitlement exhausted".into(),
                ));
            }
        }
        for instance in instances {
            bind_instance_insert(sqlx::query(INSTANCE_INSERT_SQL), instance)?
                .execute(&mut *connection)
                .await?;
        }
        u64::try_from(instances.len())
            .map_err(|error| StorageError::Query(format!("batch size conversion: {error}")))
    }
    .await;
        match result {
            Ok(count) => {
                connection.commit().await?;
                Ok(count)
            }
            Err(error) => {
                let _ = connection.rollback().await;
                Err(error)
            }
        }
    }

    async fn create_prepared_instances(
        &self,
        instances: &[crate::externalizing::PreparedInstance],
    ) -> Result<u64, StorageError> {
        use super::instances::INSTANCE_INSERT_SQL;
        use super::instances::bind_instance_insert;
        use super::instances::insert_externalized_row;
        let storage = self;
        let prepared = instances;

        if prepared.is_empty() {
            return Ok(0);
        }

        let mut tx = storage.pool.begin().await?;

        // Step 1: insert marker-swapped task_instances rows first so the FK
        // on externalized_state.instance_id is satisfied when children land.
        for entry in prepared {
            let inst = &entry.instance;
            bind_instance_insert(sqlx::query(INSTANCE_INSERT_SQL), inst)?
                .execute(&mut *tx)
                .await?;
        }

        // Step 2: externalized rows (per-instance keyed).
        for entry in prepared {
            for (ref_key, payload) in &entry.payloads {
                insert_externalized_row(&mut tx, entry.instance.id, ref_key, payload).await?;
            }
        }

        tx.commit().await?;
        Ok(prepared.len() as u64)
    }

    async fn update_prepared_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        payloads: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        use super::helpers::ts;
        use super::instances::insert_externalized_row;
        use chrono::Utc;
        let storage = self;

        let ctx_str = serde_json::to_string(context)?;

        let mut tx = storage.pool.begin().await?;

        for (ref_key, payload) in payloads {
            insert_externalized_row(&mut tx, id, ref_key, payload).await?;
        }

        sqlx::query("UPDATE task_instances SET context=?2, updated_at=?3 WHERE id=?1")
            .bind(id.to_string())
            .bind(ctx_str)
            .bind(ts(Utc::now()))
            .execute(&mut *tx)
            .await?;

        tx.commit().await?;
        Ok(())
    }

    async fn update_prepared_context_cas(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        payloads: &[crate::externalizing::ExternalizedRef],
        expected_updated_at: DateTime<Utc>,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        use super::instances::insert_externalized_row;
        use super::instances::update_context_cas_on;

        let storage = self;

        let mut tx = if let Some(token) = claim_token {
            let Some(tx) = super::claimed_writes::begin(storage, id, token).await? else {
                return Ok(false);
            };
            tx
        } else {
            super::helpers::begin_immediate(&storage.pool).await?
        };
        if !update_context_cas_on(&mut tx, id, context, expected_updated_at).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        for (key, payload) in payloads {
            insert_externalized_row(&mut tx, id, key, payload).await?;
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn create_instance_externalized(
        &self,
        instance: &TaskInstance,
        threshold_bytes: u32,
    ) -> Result<(), StorageError> {
        use super::instances::INSTANCE_INSERT_SQL;
        use super::instances::bind_instance_insert;
        use super::instances::insert_externalized_row;

        let storage = self;

        let mut inst_clone = instance.clone();
        crate::externalizing::escape_literals(&mut inst_clone.context.data);
        let refs = crate::externalizing::externalize_fields(
            &mut inst_clone.context.data,
            &instance.id.into_uuid().to_string(),
            threshold_bytes,
        );

        let mut tx = storage.pool.begin().await?;

        // Parent row must exist before children so the FK
        // (externalized_state.instance_id -> task_instances.id) is satisfied.
        bind_instance_insert(sqlx::query(INSTANCE_INSERT_SQL), &inst_clone)?
            .execute(&mut *tx)
            .await?;

        for (ref_key, payload) in &refs {
            insert_externalized_row(&mut tx, instance.id, ref_key, payload).await?;
        }

        tx.commit().await?;
        Ok(())
    }

    async fn create_instances_batch_externalized(
        &self,
        instances: &[TaskInstance],
        threshold_bytes: u32,
    ) -> Result<u64, StorageError> {
        if instances.is_empty() {
            return Ok(0);
        }

        let prepared: Vec<_> = instances
            .iter()
            .cloned()
            .map(|mut instance| {
                crate::externalizing::escape_literals(&mut instance.context.data);
                let payloads = crate::externalizing::externalize_fields(
                    &mut instance.context.data,
                    &instance.id.to_string(),
                    threshold_bytes,
                );
                crate::externalizing::PreparedInstance { instance, payloads }
            })
            .collect();
        self.create_prepared_instances(&prepared).await
    }

    async fn get_instance_for_caller(
        &self,
        caller: InstanceId,
        tenant: &TenantId,
        target: InstanceId,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let storage = self;

        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT target.* FROM task_instances target JOIN task_instances caller ON caller.id = ?1
         WHERE target.id = ?3 AND {}",
        super::mobile_execution::coordination_predicate()
    )))
        .bind(caller.to_string())
        .bind(tenant.as_str())
        .bind(target.to_string())
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref().map(row_to_instance).transpose()
    }

    async fn get_mobile_instance(
        &self,
        access: &crate::MobileInstanceAccess,
        id: InstanceId,
    ) -> Result<Option<TaskInstance>, StorageError> {
        use super::mobile_access::selection;

        let storage = self;

        let row = selection(access, id, "i.*", false)
            .build()
            .fetch_optional(&storage.pool)
            .await?;
        row.as_ref().map(row_to_instance).transpose()
    }
    async fn cancel_mobile_instance(
        &self,
        access: &crate::MobileInstanceAccess,
        id: InstanceId,
    ) -> Result<Option<InstanceState>, StorageError> {
        use super::mobile_access::selection;

        let storage = self;

        // Account retirement and all row changes serialize against this reservation.
        let mut transaction = begin_immediate(&storage.pool).await?;
        let state: Option<String> = selection(access, id, "i.state", false)
            .build_query_scalar()
            .fetch_optional(&mut *transaction)
            .await?;
        let Some(state) = state else { return Ok(None) };
        let state = state
            .parse::<InstanceState>()
            .map_err(StorageError::Query)?;
        if state.is_terminal() {
            transaction.commit().await?;
            return Ok(Some(state));
        }
        let current: Option<String> = selection(access, id, "i.state", true)
            .build_query_scalar()
            .fetch_optional(&mut *transaction)
            .await?;
        if current.is_none() {
            return Ok(None);
        }
        sqlx::query("UPDATE task_instances SET state='cancelled',claimed_at=NULL,next_fire_at=NULL,updated_at=?2 WHERE id=?1")
        .bind(id.to_string()).bind(ts(chrono::Utc::now())).execute(&mut *transaction).await?;
        let tenant: String = sqlx::query_scalar("SELECT tenant_id FROM task_instances WHERE id=?1")
            .bind(id.to_string())
            .fetch_one(&mut *transaction)
            .await?;
        let tenant = orch8_types::ids::TenantId::new(tenant).map_err(StorageError::Constraint)?;
        super::capsule_export::retire(&mut transaction, &tenant, Some(id)).await?;
        transaction.commit().await?;
        Ok(Some(InstanceState::Cancelled))
    }

    async fn complete_mobile_step(
        &self,
        access: &crate::MobileInstanceAccess,
        expected_updated_at: DateTime<Utc>,
        context: &orch8_types::context::ExecutionContext,
        signal: &orch8_types::signal::Signal,
    ) -> Result<bool, StorageError> {
        use super::mobile_access::selection;

        let storage = self;

        let step = crate::mobile_access::completion_step(signal)?;
        let context_json = serde_json::to_string(context)?;
        let mut transaction = begin_immediate(&storage.pool).await?;
        let mut query = selection(access, signal.instance_id, "i.id", true);
        query
        .push(" AND i.state='waiting' AND i.updated_at=")
        .push_bind(ts(expected_updated_at))
        .push(" AND ((NOT EXISTS(SELECT 1 FROM execution_tree n WHERE n.instance_id=i.id) AND CASE WHEN json_valid(i.context) THEN json_extract(i.context,'$.runtime.current_step') END=")
        .push_bind(step)
        .push(") OR EXISTS(SELECT 1 FROM execution_tree n WHERE n.instance_id=i.id AND n.block_type='step' AND n.state='waiting' AND n.block_id=")
        .push_bind(step)
        .push("))");
        let target: Option<String> = query
            .build_query_scalar()
            .fetch_optional(&mut *transaction)
            .await?;
        if target.is_none() {
            return Ok(false);
        }
        let now = ts(chrono::Utc::now());
        sqlx::query("UPDATE task_instances SET context=?2,state='scheduled',claimed_at=NULL,next_fire_at=?3,updated_at=?3 WHERE id=?1")
        .bind(signal.instance_id.to_string()).bind(context_json).bind(now)
        .execute(&mut *transaction).await?;
        super::signals::bind_signal_insert(sqlx::query(super::signals::SIGNAL_INSERT_SQL), signal)?
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        Ok(true)
    }

    async fn get_instance(&self, id: InstanceId) -> Result<Option<TaskInstance>, StorageError> {
        use super::instances::get_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        get_on(&mut conn, id).await
    }

    #[tracing::instrument(
        name = "claim_due",
        target = "orch8_storage::sqlite::instances",
        skip(self),
        fields(limit, max_per_tenant)
    )]
    async fn claim_due_instances(
        &self,
        now: DateTime<Utc>,
        limit: u32,
        max_per_tenant: u32,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        use super::helpers::ts;
        use super::instances::claim_due_inner;
        let storage = self;

        let now_s = ts(now);

        // Acquire the write lock up-front with BEGIN IMMEDIATE. The sqlx default
        // is BEGIN DEFERRED, which only upgrades to a write lock when the first
        // UPDATE executes — by that time two concurrent workers can have already
        // run the SELECT and picked the same scheduled rows. The loser then gets
        // SQLITE_BUSY on COMMIT and that worker's tick is wasted. IMMEDIATE
        // serialises claim_due calls, which is the closest SQLite analogue to
        // Postgres' `FOR UPDATE SKIP LOCKED`.
        let mut conn = super::helpers::begin_immediate(&storage.pool).await?;

        let result = claim_due_inner(&mut conn, &now_s, limit, max_per_tenant).await;

        match result {
            Ok(instances) => {
                conn.commit().await?;
                Ok(instances)
            }
            Err(e) => {
                // The transaction guard also rolls back if the future is cancelled.
                let _ = conn.rollback().await;
                Err(e)
            }
        }
    }

    async fn has_due_higher_priority(
        &self,
        now: chrono::DateTime<chrono::Utc>,
        priority: orch8_types::instance::Priority,
    ) -> Result<bool, StorageError> {
        let store = self;

        let exists: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS(
            SELECT 1 FROM task_instances
            WHERE state = 'scheduled' AND NOT EXISTS (SELECT 1 FROM delegation_proxy_instances relay WHERE relay.instance_id=task_instances.id) AND {scope}
              AND (next_fire_at IS NULL OR next_fire_at <= ?1)
              AND priority > ?2
        )",
        scope = super::mobile_execution::ALLOWED
    )))
    .bind(now.to_rfc3339())
    .bind(priority as i16)
    .fetch_one(&store.pool)
    .await?;
        Ok(exists != 0)
    }

    async fn update_instance_state(
        &self,
        id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
            "UPDATE task_instances SET state=?2, next_fire_at=?3, updated_at=?4 WHERE id=?1",
        )
        .bind(id.to_string())
        .bind(new_state.to_string())
        .bind(next_fire_at.map(ts))
        .bind(ts(Utc::now()))
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn batch_reschedule_instances(
        &self,
        ids: &[InstanceId],
        fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let storage = self;

        if ids.is_empty() {
            return Ok(());
        }
        let now_s = ts(Utc::now());
        let fire_s = ts(fire_at);
        let mut qb =
            sqlx::QueryBuilder::new("UPDATE task_instances SET state='scheduled', next_fire_at=");
        qb.push_bind(&fire_s);
        qb.push(", updated_at=");
        qb.push_bind(&now_s);
        qb.push(" WHERE id IN (");
        let mut separated = qb.separated(",");
        for id in ids {
            separated.push_bind(id.to_string());
        }
        separated.push_unseparated(")");
        qb.push(" AND ");
        qb.push(super::mobile_execution::ALLOWED);
        qb.build().execute(&storage.pool).await?;
        Ok(())
    }

    async fn conditional_update_instance_state(
        &self,
        id: InstanceId,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        use super::instances::conditional_update_state_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        conditional_update_state_on(&mut conn, id, expected_state, new_state, next_fire_at).await
    }

    async fn conditional_update_claimed_instance_state(
        &self,
        id: InstanceId,
        claimed_at: DateTime<Utc>,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        let storage = self;

        let result = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE task_instances SET state=?2, next_fire_at=?3, updated_at=?4 \
         WHERE id=?1 AND state=?5 AND claimed_at=?6 AND {scope}",
            scope = super::mobile_execution::ALLOWED
        )))
        .bind(id.to_string())
        .bind(new_state.to_string())
        .bind(next_fire_at.map(ts))
        .bind(ts(Utc::now()))
        .bind(expected_state.to_string())
        .bind(ts(claimed_at))
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn commit_lifecycle_transition(
        &self,
        transition: crate::LifecycleTransition<'_>,
    ) -> Result<bool, StorageError> {
        use super::instances::write_lifecycle;

        let storage = self;

        write_lifecycle(storage, transition, true).await
    }

    async fn conditional_update_instance_state_with_outbox(
        &self,
        id: InstanceId,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError> {
        use super::instances::write_lifecycle;

        let storage = self;

        write_lifecycle(
            storage,
            crate::LifecycleTransition {
                instance_id: id,
                claim_token: None,
                from: expected_state,
                to: new_state,
                next_fire_at,
                webhooks: entries,
            },
            false,
        )
        .await
    }

    async fn conditional_update_claimed_instance_state_with_outbox(
        &self,
        id: InstanceId,
        claimed_at: DateTime<Utc>,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError> {
        use super::instances::write_lifecycle;

        let storage = self;

        write_lifecycle(
            storage,
            crate::LifecycleTransition {
                instance_id: id,
                claim_token: Some(claimed_at),
                from: expected_state,
                to: new_state,
                next_fire_at,
                webhooks: entries,
            },
            false,
        )
        .await
    }

    async fn update_instance_context_externalized(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        threshold_bytes: u32,
    ) -> Result<(), StorageError> {
        let mut ctx_clone = context.clone();
        let refs = crate::externalizing::externalize_fields(
            &mut ctx_clone.data,
            &id.to_string(),
            threshold_bytes,
        );
        self.update_prepared_context(id, &ctx_clone, &refs).await
    }

    async fn update_instance_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("UPDATE task_instances SET context=?2, updated_at=?3 WHERE id=?1")
            .bind(id.to_string())
            .bind(serde_json::to_string(context)?)
            .bind(ts(Utc::now()))
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn update_instance_context_cas_claimed(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        expected_updated_at: DateTime<Utc>,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<bool>, StorageError> {
        use super::claimed_writes::begin;

        let store = self;
        let expected = expected_updated_at;

        let Some(mut tx) = begin(store, id, claim_token).await? else {
            return Ok(None);
        };
        let changed =
            super::instances::update_context_cas_on(&mut tx, id, context, expected).await?;
        tx.commit().await?;
        Ok(Some(changed))
    }
    async fn merge_context_data_claimed(
        &self,
        id: InstanceId,
        key: &str,
        value: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;

        let store = self;

        let Some(mut tx) = begin(store, id, claim_token).await? else {
            return Ok(false);
        };
        super::instances::merge_context_data_on(&mut tx, id, key, value).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn update_instance_context_cas(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::instances::update_context_cas_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        update_context_cas_on(&mut conn, id, context, expected_updated_at).await
    }

    async fn ensure_instance_run_started(
        &self,
        id: InstanceId,
        run_id: &str,
        started_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        use super::instances::ensure_instance_run_started_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        ensure_instance_run_started_on(&mut conn, id, run_id, started_at).await
    }

    async fn ensure_instance_run_started_claimed(
        &self,
        id: InstanceId,
        run_id: &str,
        started_at: DateTime<Utc>,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;

        let store = self;
        let token = claim_token;

        let Some(mut tx) = begin(store, id, token).await? else {
            return Ok(false);
        };
        super::instances::ensure_instance_run_started_on(&mut tx, id, run_id, started_at).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn reset_instance_run(&self, id: InstanceId, run_id: &str) -> Result<(), StorageError> {
        use super::instances::reset_instance_run_on;

        let storage = self;

        let mut tx = storage.pool.begin().await?;
        reset_instance_run_on(&mut tx, id, run_id).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn increment_total_steps_claimed(
        &self,
        tenant_id: &TenantId,
        id: InstanceId,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u32>, StorageError> {
        super::step_counter::increment(self, tenant_id, id, claim_token).await
    }

    async fn increment_total_steps(&self, id: InstanceId) -> Result<u32, StorageError> {
        let storage = self;

        let new_total: Option<i64> = sqlx::query_scalar(
            "UPDATE task_instances \
         SET context = json_set(context, '$.runtime.total_steps_executed', \
             COALESCE(json_extract(context, '$.runtime.total_steps_executed'), 0) + 1), \
             updated_at = ?2 \
         WHERE id = ?1 \
         RETURNING json_extract(context, '$.runtime.total_steps_executed')",
        )
        .bind(id.to_string())
        .bind(ts(Utc::now()))
        .fetch_optional(&storage.pool)
        .await?;
        Ok(new_total.map_or(0, |n| u32::try_from(n.max(0)).unwrap_or(u32::MAX)))
    }

    async fn update_instance_current_step_started_at(
        &self,
        id: InstanceId,
        started_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let storage = self;

        // Bind the raw RFC-3339 string (not a JSON-encoded Value) so SQLite's
        // json_set treats it as a plain string and wraps it in quotes once.
        sqlx::query(
            "UPDATE task_instances \
         SET context = json_set(context, '$.runtime.current_step_started_at', ?2), \
             updated_at = ?3 \
         WHERE id = ?1",
        )
        .bind(id.to_string())
        .bind(started_at.to_rfc3339())
        .bind(ts(Utc::now()))
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn update_instance_sequence(
        &self,
        id: InstanceId,
        new_sequence_id: SequenceId,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("UPDATE task_instances SET sequence_id=?2, updated_at=?3 WHERE id=?1")
            .bind(id.to_string())
            .bind(new_sequence_id.into_uuid().to_string())
            .bind(ts(Utc::now()))
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn merge_context_data(
        &self,
        id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        use super::instances::merge_context_data_on;

        let storage = self;

        // RAII rollback also covers cancellation between the read and write.
        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        merge_context_data_on(&mut tx, id, key, value).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn merge_instance_metadata_claimed(
        &self,
        id: InstanceId,
        patch: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;

        let store = self;
        let token = claim_token;

        let Some(mut tx) = begin(store, id, token).await? else {
            return Ok(false);
        };
        super::instances::merge_metadata_on(&mut tx, id, patch).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn merge_instance_metadata(
        &self,
        id: InstanceId,
        patch: &serde_json::Value,
    ) -> Result<(), StorageError> {
        use super::instances::merge_metadata_on;

        let storage = self;

        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        merge_metadata_on(&mut tx, id, patch).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn next_recoverable_work_at(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        use super::terminal::db_time;
        use super::terminal::{RECOVERABLE_WORK_SQL, sql};

        let store = self;

        let due: Option<String> =
            sqlx::query_scalar(sqlx::AssertSqlSafe(sql(RECOVERABLE_WORK_SQL)))
                .bind(db_time(now))
                .fetch_one(&store.pool)
                .await?;
        due.map(|value| {
            chrono::DateTime::parse_from_rfc3339(&value)
                .map(|at| at.with_timezone(&chrono::Utc))
                .map_err(|error| orch8_types::error::StorageError::Query(error.to_string()))
        })
        .transpose()
    }
    async fn claim_terminal_intents(
        &self,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::terminal::TerminalClaim>, StorageError> {
        terminal::claim(self, now, lease_until, limit).await
    }
    async fn load_encoded_terminal_payloads(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        ref_keys: &[String],
    ) -> Result<Vec<orch8_types::terminal::TerminalExternalizedPayload>, StorageError> {
        terminal::load_payloads(self, claim, ref_keys).await
    }
    async fn reconcile_terminal_claim(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        retry_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        terminal::reconcile(self, claim, retry_at).await
    }
    async fn terminal_claim_is_current(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
    ) -> Result<bool, StorageError> {
        terminal::claim_is_current(self, claim).await
    }
    async fn begin_terminal_dispatch(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        step: &str,
    ) -> Result<orch8_types::terminal::TerminalDispatch, StorageError> {
        terminal::begin_dispatch(self, claim, step).await
    }
    async fn complete_terminal_dispatch(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        step: &str,
        output: Option<&orch8_types::output::BlockOutput>,
    ) -> Result<bool, StorageError> {
        terminal::complete_dispatch(self, claim, step, output).await
    }
    async fn enqueue_terminal_webhooks(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError> {
        terminal::enqueue_webhooks(self, claim, entries).await
    }
    async fn settle_terminal_intent(
        &self,
        claim: &orch8_types::terminal::TerminalClaim,
        ambiguous: bool,
        retry_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        terminal::settle(self, claim, ambiguous, retry_at).await
    }
    async fn list_due_waiting_deadlines(
        &self,
        now: DateTime<Utc>,
        after: Option<&orch8_types::deadline::DeadlineCursor>,
        limit: u32,
    ) -> Result<Vec<orch8_types::deadline::DueDeadline>, StorageError> {
        let store = self;

        super::release_activation::require(store).await?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let query = format!(
            "SELECT * FROM task_instances WHERE state='waiting' AND deadline_at <= ?1 AND (?2 IS NULL OR (deadline_at,id) > (?2,?3)) AND {} ORDER BY deadline_at,id LIMIT ?4",
            super::mobile_execution::ALLOWED
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(super::helpers::ts(now))
            .bind(after.map(|c| super::helpers::ts(c.due_at)))
            .bind(after.map(|c| c.instance_id.to_string()))
            .bind(i64::from(limit.min(1024)))
            .fetch_all(&store.pool)
            .await?;
        rows.into_iter()
            .map(|row| {
                let raw: String = row.try_get("deadline_at")?;
                let due_at = DateTime::parse_from_rfc3339(&raw)
                    .map_err(|e| StorageError::Query(e.to_string()))?
                    .with_timezone(&Utc);
                let instance = super::helpers::row_to_instance(&row)?;
                Ok(DueDeadline {
                    cursor: DeadlineCursor {
                        due_at,
                        instance_id: instance.id,
                    },
                    instance,
                })
            })
            .collect()
    }
    async fn replace_waiting_deadlines(
        &self,
        id: InstanceId,
        tenant: &TenantId,
        expected_updated_at: DateTime<Utc>,
        registrations: &[orch8_types::deadline::DeadlineRegistration],
    ) -> Result<bool, StorageError> {
        use super::deadlines::replace_on;

        let store = self;

        let mut tx = super::helpers::begin_immediate(&store.pool).await?;
        let matched = sqlx::query("SELECT id FROM task_instances WHERE id=?1 AND tenant_id=?2 AND updated_at=?3 AND state='waiting'")
        .bind(id.to_string()).bind(tenant.as_str()).bind(super::helpers::ts(expected_updated_at)).fetch_optional(&mut *tx).await?;
        if matched.is_none() {
            tx.rollback().await?;
            return Ok(false);
        }
        replace_on(&mut tx, id, registrations).await?;
        tx.commit().await?;
        Ok(true)
    }
    async fn list_instances(
        &self,
        filter: &InstanceFilter,
        pagination: &Pagination,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        use super::helpers::apply_filter_sql;
        use super::helpers::row_to_instance;
        let storage = self;

        let mut qb = sqlx::QueryBuilder::new("SELECT * FROM task_instances WHERE 1=1");
        apply_filter_sql(&mut qb, filter);

        if pagination.sort_ascending {
            qb.push(" ORDER BY updated_at ASC, id ASC LIMIT ");
        } else {
            qb.push(" ORDER BY updated_at DESC, id DESC LIMIT ");
        }
        qb.push_bind(i64::from(pagination.limit.min(1000)));
        qb.push(" OFFSET ");
        qb.push_bind(i64::try_from(pagination.offset).unwrap_or(i64::MAX));

        let rows = qb.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_instance).collect()
    }

    async fn list_instances_keyset(
        &self,
        filter: &InstanceFilter,
        before: Option<InstanceId>,
        limit: u32,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        let storage = self;

        let mut qb = sqlx::QueryBuilder::new("SELECT * FROM task_instances WHERE 1=1");
        apply_filter_sql(&mut qb, filter);
        if let Some(before) = before {
            qb.push(" AND id < ");
            qb.push_bind(before.into_uuid().to_string());
        }
        qb.push(" ORDER BY id DESC LIMIT ");
        qb.push_bind(i64::from(limit.min(1000)));
        let rows = qb.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_instance).collect()
    }

    async fn list_waiting_with_trees(
        &self,
        filter: &InstanceFilter,
        pagination: &Pagination,
    ) -> Result<Vec<(TaskInstance, Vec<ExecutionNode>)>, StorageError> {
        use std::collections::HashMap;

        let storage = self;

        // 1. Filtered Waiting instances.
        let waiting_filter = InstanceFilter {
            states: Some(vec![InstanceState::Waiting]),
            tenant_id: filter.tenant_id.clone(),
            namespace: filter.namespace.clone(),
            sub_tenant: filter.sub_tenant.clone(),
            ..InstanceFilter::default()
        };
        let instances = self.list_instances(&waiting_filter, pagination).await?;
        if instances.is_empty() {
            return Ok(Vec::new());
        }

        // 2. One batched SELECT for all execution trees (mirrors the Postgres
        // backend's `ANY($1)` pattern, but SQLite requires an explicit `IN (...)`
        // list). Replaces the previous per-instance N+1 loop which issued one
        // round-trip per row.
        let mut qb = sqlx::QueryBuilder::new("SELECT * FROM execution_tree WHERE instance_id IN (");
        let mut sep = qb.separated(", ");
        for inst in &instances {
            sep.push_bind(inst.id.into_uuid().to_string());
        }
        sep.push_unseparated(") ORDER BY id");

        let rows = qb.build().fetch_all(&storage.pool).await?;
        let mut trees: HashMap<InstanceId, Vec<orch8_types::execution::ExecutionNode>> =
            instances.iter().map(|i| (i.id, Vec::new())).collect();
        for row in &rows {
            let node = super::helpers::row_to_node(row)?;
            trees.entry(node.instance_id).or_default().push(node);
        }

        Ok(instances
            .into_iter()
            .map(|inst| {
                let tree = trees.remove(&inst.id).unwrap_or_default();
                (inst, tree)
            })
            .collect())
    }

    async fn count_instances(&self, filter: &InstanceFilter) -> Result<u64, StorageError> {
        let storage = self;

        let mut qb =
            sqlx::QueryBuilder::new("SELECT COUNT(*) as cnt FROM task_instances WHERE 1=1");
        apply_filter_sql(&mut qb, filter);

        let row = qb.build().fetch_one(&storage.pool).await?;
        Ok(row.get::<i64, _>("cnt") as u64)
    }

    async fn any_instance_in_state(&self, state: InstanceState) -> Result<bool, StorageError> {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM task_instances WHERE state = ?1)")
                .bind(state.to_string())
                .fetch_one(&self.pool)
                .await?;
        Ok(exists)
    }

    async fn bulk_update_state(
        &self,
        filter: &InstanceFilter,
        new_state: InstanceState,
    ) -> Result<u64, StorageError> {
        let storage = self;

        let mut qb = sqlx::QueryBuilder::new("UPDATE task_instances SET state=");
        qb.push_bind(new_state.to_string());
        qb.push(", updated_at=");
        qb.push_bind(ts(Utc::now()));
        qb.push(" WHERE 1=1");
        apply_filter_sql(&mut qb, filter);

        let result = qb.build().execute(&storage.pool).await?;
        Ok(result.rows_affected())
    }

    async fn bulk_reschedule(
        &self,
        filter: &InstanceFilter,
        offset_secs: i64,
    ) -> Result<u64, StorageError> {
        use super::instances::BULK_RESCHEDULE_MAX_OFFSET_SECS;

        let storage = self;

        // Validate the numeric range to prevent overflow/unreasonable values.
        if offset_secs.abs() > BULK_RESCHEDULE_MAX_OFFSET_SECS {
            return Err(StorageError::Query(format!(
                "bulk_reschedule offset too large: {offset_secs}"
            )));
        }
        let offset = chrono::Duration::seconds(offset_secs);

        // Shift in Rust and write back with `ts()`. SQLite's `datetime(x, '+N
        // seconds')` returns `YYYY-MM-DD HH:MM:SS` (space separator), which
        // sorts *before* every RFC 3339 `YYYY-MM-DDTHH:...` value the claim
        // query compares against -- so every rescheduled instance fired
        // immediately regardless of the offset.
        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        let mut qb = sqlx::QueryBuilder::new(
            "SELECT id, next_fire_at FROM task_instances WHERE state='scheduled'",
        );
        apply_filter_sql(&mut qb, filter);
        let rows = qb.build().fetch_all(&mut *tx).await?;
        let now = ts(Utc::now());
        let mut updated = 0u64;
        for row in &rows {
            let id: String = row.get("id");
            // NULL (fire now) stays NULL, matching Postgres `NULL + interval`.
            let shifted = row
                .get::<Option<String>, _>("next_fire_at")
                .map(|raw| {
                    super::helpers::parse_ts(&raw)?
                        .checked_add_signed(offset)
                        .map(ts)
                        .ok_or_else(|| {
                            StorageError::Query("bulk_reschedule: timestamp overflow".into())
                        })
                })
                .transpose()?;
            updated +=
                sqlx::query("UPDATE task_instances SET next_fire_at=?1, updated_at=?2 WHERE id=?3")
                    .bind(shifted)
                    .bind(&now)
                    .bind(&id)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();
        }
        tx.commit().await?;
        Ok(updated)
    }

    // === Idempotency ===

    async fn find_by_idempotency_key(
        &self,
        tenant_id: &TenantId,
        idempotency_key: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let storage = self;

        let row = sqlx::query(
            "SELECT * FROM task_instances WHERE tenant_id=?1 AND idempotency_key=?2 LIMIT 1",
        )
        .bind(tenant_id.as_str())
        .bind(idempotency_key)
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref().map(row_to_instance).transpose()
    }

    // === Concurrency ===

    async fn count_running_by_concurrency_key(
        &self,
        tenant_id: &str,
        concurrency_key: &str,
    ) -> Result<i64, StorageError> {
        let storage = self;

        let row = sqlx::query(
            "SELECT COUNT(*) as cnt FROM task_instances \
         WHERE tenant_id=?1 AND concurrency_key=?2 AND state='running'",
        )
        .bind(tenant_id)
        .bind(concurrency_key)
        .fetch_one(&storage.pool)
        .await?;
        Ok(row.get::<i64, _>("cnt"))
    }

    async fn count_running_by_concurrency_keys(
        &self,
        keys: &[(&str, &str)],
    ) -> Result<std::collections::HashMap<(String, String), i64>, StorageError> {
        let storage = self;

        if keys.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let mut map = std::collections::HashMap::with_capacity(keys.len());
        // 2 binds per pair; stay well under SQLite's bind-parameter limit.
        for chunk in keys.chunks(400) {
            let mut qb = sqlx::QueryBuilder::new(
                "SELECT tenant_id, concurrency_key, COUNT(*) as cnt FROM task_instances \
             WHERE state='running' AND (",
            );
            for (i, (tenant, key)) in chunk.iter().enumerate() {
                if i > 0 {
                    qb.push(" OR ");
                }
                qb.push("(tenant_id=");
                qb.push_bind(*tenant);
                qb.push(" AND concurrency_key=");
                qb.push_bind(*key);
                qb.push(")");
            }
            qb.push(") GROUP BY tenant_id, concurrency_key");
            for row in qb.build().fetch_all(&storage.pool).await? {
                let tenant: String = row.get("tenant_id");
                let key: String = row.get("concurrency_key");
                map.insert((tenant, key), row.get::<i64, _>("cnt"));
            }
        }
        Ok(map)
    }

    async fn concurrency_position(
        &self,
        instance_id: InstanceId,
        concurrency_key: &str,
    ) -> Result<i64, StorageError> {
        let storage = self;

        // Order by `(created_at, id)`. IDs are UUIDv7 so the 48-bit timestamp
        // prefix gives us FIFO-on-`id` at ms granularity — within a single ms
        // v7 falls back to 74 random bits, so `created_at` leads and `id`
        // tiebreaks to keep position assignment deterministic for same-ms
        // arrivals. Matches the Postgres backend.
        //
        // Uses a COUNT query instead of fetching all rows and linearly
        // searching, avoiding O(n) memory and CPU per check on busy keys.
        let row: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM task_instances
         WHERE concurrency_key = ?1 AND state = 'running'
           AND tenant_id = (SELECT tenant_id FROM task_instances WHERE id = ?2)
           AND (created_at < (SELECT created_at FROM task_instances WHERE id = ?2)
                OR (created_at = (SELECT created_at FROM task_instances WHERE id = ?2)
                    AND id <= ?2))",
        )
        .bind(concurrency_key)
        .bind(instance_id.into_uuid().to_string())
        .fetch_one(&storage.pool)
        .await?;
        Ok(row.0)
    }

    // === Recovery ===

    async fn recover_stale_instances(
        &self,
        stale_threshold: Duration,
    ) -> Result<u64, StorageError> {
        let storage = self;

        let cutoff = chrono::Utc::now()
            - chrono::Duration::from_std(stale_threshold)
                .unwrap_or_else(|_| chrono::Duration::seconds(300));
        // `running` only — never `waiting`: parked waiters (human-review gates,
        // wait-for-event) never heartbeat, so every reaper pass used to recycle
        // them (claim → re-park, one audit row per park). Their liveness
        // contract is the deadline/timeout sweep, not the lease. Parity with the
        // Postgres impl.
        //
        // Reset next_fire_at as well (parity with the Postgres impl): a stale
        // instance may carry a far-future next_fire_at from before it wedged, and
        // claim_due would otherwise not pick the recovered instance up until that
        // time naturally arrives.
        let result = sqlx::query(
        "UPDATE task_instances SET state='scheduled', next_fire_at=?1, updated_at=?1, claimed_at=NULL WHERE state='running' AND updated_at < ?2",
    )
    .bind(ts(chrono::Utc::now()))
    .bind(ts(cutoff))
    .execute(&storage.pool)
    .await
    ?;
        Ok(result.rows_affected())
    }

    async fn verify_instance_claim(
        &self,
        instance_id: InstanceId,
        tenant_id: &TenantId,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS(SELECT 1 FROM task_instances WHERE id=?1 AND tenant_id=?2 AND state='running' AND claimed_at=?3 AND NOT EXISTS (SELECT 1 FROM delegation_proxy_instances relay WHERE relay.instance_id=task_instances.id) AND {scope})",
            scope = mobile_execution::ALLOWED
        )))
        .bind(instance_id.to_string()).bind(tenant_id.as_str()).bind(claimed_at.to_rfc3339())
        .fetch_one(&self.pool).await.map_err(Into::into)
    }

    async fn heartbeat_instance(
        &self,
        instance_id: InstanceId,
        claimed_at: DateTime<Utc>,
    ) -> Result<crate::InstanceLease, StorageError> {
        let storage = self;

        let id = instance_id.into_uuid().to_string();
        let token = ts(claimed_at);
        let renewed = sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE task_instances SET updated_at=?1 WHERE id=?2 AND state IN ('running', 'waiting') AND claimed_at=?3 AND {scope}", scope = super::mobile_execution::ALLOWED)))
    .bind(ts(chrono::Utc::now()))
    .bind(&id)
    .bind(&token)
    .execute(&storage.pool)
    .await?;
        if renewed.rows_affected() > 0 {
            return Ok(crate::InstanceLease::Held);
        }
        // Not renewed: either the instance legitimately left Running/Waiting
        // under this claim (still ours), or the token was cleared/replaced.
        let owned: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT claimed_at = ?2 FROM task_instances WHERE id = ?1 AND {scope}",
            scope = super::mobile_execution::ALLOWED
        )))
        .bind(&id)
        .bind(&token)
        .fetch_optional(&storage.pool)
        .await?
        .flatten();
        Ok(if owned == Some(1) {
            crate::InstanceLease::Held
        } else {
            crate::InstanceLease::Lost
        })
    }

    // === Sub-Sequences ===

    async fn get_child_instances(
        &self,
        parent_instance_id: InstanceId,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        let storage = self;

        let rows = sqlx::query(
            "SELECT * FROM task_instances WHERE parent_instance_id=?1 ORDER BY created_at, id",
        )
        .bind(parent_instance_id.into_uuid().to_string())
        .fetch_all(&storage.pool)
        .await?;
        rows.iter().map(row_to_instance).collect()
    }

    async fn get_child_for_activation(
        &self,
        parent_instance_id: InstanceId,
        block_id: &str,
        activation: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let storage = self;
        let parent = parent_instance_id;
        let block = block_id;

        let row = sqlx::query(crate::child_lookup::SQLITE)
            .bind(parent.into_uuid().to_string())
            .bind(block)
            .bind(activation)
            .fetch_optional(&storage.pool)
            .await?;
        row.as_ref().map(row_to_instance).transpose()
    }

    async fn get_child_for_adoption(
        &self,
        parent_instance_id: InstanceId,
        block_id: &str,
        activation_suffix: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let storage = self;
        let parent = parent_instance_id;
        let block = block_id;
        let suffix = activation_suffix;

        let row = sqlx::query(crate::child_adoption::SQLITE)
            .bind(parent.into_uuid().to_string())
            .bind(block)
            .bind(suffix)
            .fetch_optional(&storage.pool)
            .await?;
        row.as_ref().map(row_to_instance).transpose()
    }

    async fn list_orphaned_children(&self, limit: u32) -> Result<Vec<InstanceId>, StorageError> {
        let storage = self;

        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT c.id FROM task_instances c \
         WHERE c.state IN ('scheduled', 'running', 'waiting', 'paused') \
           AND c.parent_instance_id IS NOT NULL \
           AND EXISTS ( \
               SELECT 1 FROM task_instances p \
               WHERE p.id = c.parent_instance_id \
                 AND p.state IN ('failed', 'cancelled')) \
         LIMIT ?1",
        )
        .bind(i64::from(limit))
        .fetch_all(&storage.pool)
        .await?;
        rows.iter()
            .map(|id| {
                uuid::Uuid::parse_str(id)
                    .map(InstanceId::from_uuid)
                    .map_err(|e| StorageError::Query(format!("invalid instance id {id}: {e}")))
            })
            .collect()
    }

    // === Dynamic Step Injection ===

    async fn inject_blocks(
        &self,
        instance_id: InstanceId,
        blocks_json: &serde_json::Value,
    ) -> Result<(), StorageError> {
        // `inject_blocks` is append-only. Use the transactional positional path
        // with an out-of-range index so it reads the current value under the
        // SQLite write reservation and clamps the insertion point to the end.
        self.inject_blocks_at_position(instance_id, blocks_json, Some(usize::MAX))
            .await
            .map(|_| ())
    }

    async fn inject_blocks_at_position(
        &self,
        instance_id: InstanceId,
        new_blocks_json: &serde_json::Value,
        position: Option<usize>,
    ) -> Result<serde_json::Value, StorageError> {
        use orch8_types::error::StorageError;
        use sqlx::Row as _;
        let storage = self;

        // `BEGIN DEFERRED` (the sqlx default) allows two callers to read the same
        // snapshot before either attempts the write. One then fails with
        // SQLITE_BUSY, dropping an otherwise-valid injection. Acquire SQLite's
        // write reservation before the read, mirroring claim_due's locking
        // strategy and making the documented atomic merge reliable under load.
        let mut conn = super::helpers::begin_immediate(&storage.pool).await?;

        let result = async {
            let final_value = if let Some(pos) = position {
                let row = sqlx::query("SELECT blocks FROM injected_blocks WHERE instance_id=?1")
                    .bind(instance_id.into_uuid().to_string())
                    .fetch_optional(&mut *conn)
                    .await?;
                let existing: Option<serde_json::Value> = row
                    .map(|r| serde_json::from_str::<serde_json::Value>(r.get::<&str, _>("blocks")))
                    .transpose()?;

                let mut arr = existing
                    .and_then(|v| v.as_array().cloned())
                    .unwrap_or_default();

                let new_arr = new_blocks_json.as_array().cloned().unwrap_or_default();
                let insert_at = pos.min(arr.len());
                for (i, block) in new_arr.into_iter().enumerate() {
                    arr.insert(insert_at + i, block);
                }
                serde_json::Value::Array(arr)
            } else {
                new_blocks_json.clone()
            };

            sqlx::query(
                "INSERT OR REPLACE INTO injected_blocks (instance_id, blocks) VALUES (?1, ?2)",
            )
            .bind(instance_id.into_uuid().to_string())
            .bind(serde_json::to_string(&final_value)?)
            .execute(&mut *conn)
            .await?;

            Ok::<_, StorageError>(final_value)
        }
        .await;

        match result {
            Ok(final_value) => {
                conn.commit().await?;
                Ok(final_value)
            }
            Err(e) => {
                let _ = conn.rollback().await;
                Err(e)
            }
        }
    }

    async fn get_injected_blocks(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        let storage = self;

        let row = sqlx::query("SELECT blocks FROM injected_blocks WHERE instance_id=?1")
            .bind(instance_id.into_uuid().to_string())
            .fetch_optional(&storage.pool)
            .await?;
        Ok(row
            .map(|r| serde_json::from_str(r.get::<&str, _>("blocks")))
            .transpose()?)
    }

    // === Emit Event Dedupe ===

    async fn record_or_get_emit_dedupe(
        &self,
        scope: &crate::DedupeScope,
        key: &str,
        candidate_child: InstanceId,
    ) -> Result<crate::EmitDedupeOutcome, StorageError> {
        let storage = self;

        let scope_kind = scope.kind();
        let scope_value = scope.value();
        let cand_str = candidate_child.to_string();

        let inserted = sqlx::query(
            "INSERT INTO emit_event_dedupe (scope_kind, scope_value, dedupe_key, child_instance_id)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(scope_kind, scope_value, dedupe_key) DO NOTHING",
        )
        .bind(scope_kind)
        .bind(&scope_value)
        .bind(key)
        .bind(&cand_str)
        .execute(&storage.pool)
        .await?
        .rows_affected();

        if inserted == 1 {
            return Ok(crate::EmitDedupeOutcome::Inserted);
        }

        let row: (String,) = sqlx::query_as(
            "SELECT child_instance_id FROM emit_event_dedupe
         WHERE scope_kind = ?1 AND scope_value = ?2 AND dedupe_key = ?3",
        )
        .bind(scope_kind)
        .bind(&scope_value)
        .bind(key)
        .fetch_one(&storage.pool)
        .await?;

        let existing = uuid::Uuid::parse_str(&row.0)
            .map_err(|e| StorageError::Query(format!("invalid uuid in dedupe row: {e}")))?;
        Ok(crate::EmitDedupeOutcome::AlreadyExists(
            InstanceId::from_uuid(existing),
        ))
    }

    async fn create_instance_with_dedupe(
        &self,
        scope: &crate::DedupeScope,
        key: &str,
        instance: &TaskInstance,
    ) -> Result<crate::EmitDedupeOutcome, StorageError> {
        let storage = self;

        let scope_kind = scope.kind();
        let scope_value = scope.value();
        let cand_str = instance.id.into_uuid().to_string();

        // `BEGIN IMMEDIATE` acquires the write lock up-front. With sqlx's default
        // DEFERRED begin, a concurrent dedupe race upgrades mid-transaction and
        // can fail with SQLITE_BUSY_SNAPSHOT instead of cleanly serialising —
        // same convention as `claim_due` / `workers::claim`.
        let mut conn = super::helpers::begin_immediate(&storage.pool).await?;

        let result: Result<u64, StorageError> = async {
            // Insert the child instance FIRST so any FK on emit_event_dedupe is
            // satisfied (mirrors the Postgres path after migration 031).
            super::instances::bind_instance_insert(
                sqlx::query(super::instances::INSTANCE_INSERT_SQL),
                instance,
            )?
            .execute(&mut *conn)
            .await?;

            let inserted = sqlx::query(
            "INSERT INTO emit_event_dedupe (scope_kind, scope_value, dedupe_key, child_instance_id)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(scope_kind, scope_value, dedupe_key) DO NOTHING",
        )
        .bind(scope_kind)
        .bind(&scope_value)
        .bind(key)
        .bind(&cand_str)
        .execute(&mut *conn)
        .await?
        .rows_affected();
            Ok(inserted)
        }
        .await;

        match result {
            Ok(inserted) if inserted > 0 => {
                conn.commit().await?;
                return Ok(crate::EmitDedupeOutcome::Inserted);
            }
            Ok(_) => {
                // Key already taken — rollback the unnecessary child instance,
                // then look up the existing child id outside the transaction.
                conn.rollback().await?;
            }
            Err(e) => {
                let _ = conn.rollback().await;
                return Err(e);
            }
        }
        // rollback consumes the guard and releases its pooled connection.
        let row: (String,) = sqlx::query_as(
            "SELECT child_instance_id FROM emit_event_dedupe
         WHERE scope_kind = ?1 AND scope_value = ?2 AND dedupe_key = ?3",
        )
        .bind(scope_kind)
        .bind(&scope_value)
        .bind(key)
        .fetch_one(&storage.pool)
        .await?;

        let existing = uuid::Uuid::parse_str(&row.0)
            .map_err(|e| StorageError::Query(format!("invalid uuid in dedupe row: {e}")))?;
        Ok(crate::EmitDedupeOutcome::AlreadyExists(
            InstanceId::from_uuid(existing),
        ))
    }

    async fn delete_expired_emit_event_dedupe(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        let storage = self;

        let cutoff = older_than.to_rfc3339();
        let result = sqlx::query(
            r"DELETE FROM emit_event_dedupe
          WHERE rowid IN (
              SELECT rowid FROM emit_event_dedupe
              WHERE datetime(created_at) < datetime(?1)
              LIMIT ?2
          )",
        )
        .bind(&cutoff)
        .bind(i64::from(limit))
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected())
    }

    // Bridge method for default externalization impls in InstanceStore trait.
    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        externalized::batch_save(self, instance_id, entries).await
    }
}
