//! Native postgres implementation of `InstanceStore`.

use super::PostgresStorage;
use super::rows::InstanceRow;

use super::BlockId;
use super::ExecutionNode;
use super::Uuid;
use super::async_trait;
use super::await_records;
use super::externalized;
use super::instance_tx;

use super::release_activation;
use super::restore;
use super::terminal;

use crate::release_activation::POSTGRES_APPLICATION_NAME;
use crate::release_activation::WRITER_PROTOCOL;
use chrono::DateTime;
use chrono::Utc;

use orch8_types::deadline::DeadlineCursor;

use orch8_types::deadline::DueDeadline;
use orch8_types::error::StorageError;
use orch8_types::filter::InstanceFilter;
use orch8_types::filter::Pagination;
use orch8_types::ids::InstanceId;
use orch8_types::ids::SequenceId;
use orch8_types::ids::TenantId;
use orch8_types::instance::InstanceState;
use orch8_types::instance::TaskInstance;

use sqlx::Row;
use std::collections::HashMap;
use std::time::Duration;

#[async_trait]
impl crate::InstanceStore for PostgresStorage {
    async fn begin_flat_run(
        &self,
    ) -> Result<Option<Box<dyn crate::flat_step::FlatRun>>, StorageError> {
        super::flat_step::begin(self).await.map(Some)
    }

    async fn next_scheduler_deadline(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        Ok(sqlx::query_scalar("SELECT deadline_at FROM task_instances WHERE state='waiting' AND deadline_at>$1 ORDER BY deadline_at,id LIMIT 1")
            .bind(now).fetch_optional(&self.pool).await?)
    }

    async fn require_release_activation(&self) -> Result<(), StorageError> {
        release_activation::require(self).await
    }
    async fn activate_release(&self) -> Result<(), StorageError> {
        let store = self;

        let mut tx = store.pool.begin().await?;
        // Check the entire history even on the already-active fast path.
        // An external migrator may have stopped after installing the writer floor.
        sqlx::query("LOCK TABLE _sqlx_migrations IN SHARE MODE")
            .execute(&mut *tx)
            .await?;
        let applied: Vec<(i64, bool, Vec<u8>)> = sqlx::query_as(
            "SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version",
        )
        .fetch_all(&mut *tx)
        .await?;
        let expected = super::MIGRATIONS
            .iter()
            .map(|m| (m.version, true, m.checksum.as_ref()));
        if !applied
            .iter()
            .map(|(v, ok, hash)| (*v, *ok, hash.as_slice()))
            .eq(expected)
        {
            return Err(StorageError::Migration("incomplete or incompatible migration history; apply this release's migrations before activation".into()));
        }
        let active: Option<(bool, i32)> = sqlx::query_as(
            "SELECT active,min_writer_protocol FROM engine_release_activation WHERE singleton=TRUE",
        )
        .fetch_optional(&mut *tx)
        .await?;
        if active == Some((true, WRITER_PROTOCOL as i32)) {
            tx.commit().await?;
            return Ok(());
        }
        if active != Some((false, WRITER_PROTOCOL as i32)) {
            return Err(crate::release_activation::inactive());
        }
        // Acquire table locks before the activation row, matching trigger lock
        // ordering. This closes preflight/write races without an inverted lock.
        sqlx::query("LOCK TABLE task_instances,block_outputs,execution_tree,signal_inbox,worker_tasks,effect_receipts,cluster_nodes IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *tx).await?;
        // Another activator may have completed while these table locks were
        // queued. Only the transaction that observes the inactive row under
        // this lock ordering may quarantine legacy terminal work.
        let active: Option<(bool, i32)> = sqlx::query_as(
            "SELECT active,min_writer_protocol FROM engine_release_activation WHERE singleton=TRUE FOR UPDATE",
        )
        .fetch_optional(&mut *tx)
        .await?;
        if active == Some((true, WRITER_PROTOCOL as i32)) {
            tx.commit().await?;
            return Ok(());
        }
        if active != Some((false, WRITER_PROTOCOL as i32)) {
            return Err(crate::release_activation::inactive());
        }
        let legacy_nodes: i64 =
            sqlx::query_scalar("SELECT count(*) FROM cluster_nodes WHERE status<>'stopped'")
                .fetch_one(&mut *tx)
                .await?;
        if legacy_nodes != 0 {
            return Err(StorageError::Conflict("release activation refused: non-stopped cluster nodes remain; require explicit drain/stop evidence, not heartbeat age".into()));
        }
        let sessions:i64=sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datid=(SELECT oid FROM pg_database WHERE datname=current_database()) AND backend_type='client backend' AND pid<>pg_backend_pid() AND application_name<>$1")
        .bind(POSTGRES_APPLICATION_NAME).fetch_one(&mut *tx).await?;
        if sessions != 0 {
            return Err(StorageError::Conflict("release activation refused: unmarked PostgreSQL sessions remain; stop old processes and close administrative sessions (or explicitly tag maintenance-only sessions) before retrying".into()));
        }
        // Prior callbacks may already have run under N-1. Never replay them as
        // newly complete stream events; retain explicit operator reconciliation.
        sqlx::query("UPDATE terminal_intents SET status='ambiguous',claim_token=NULL,lease_until=NULL WHERE status IN ('pending','claimed')")
        .execute(&mut *tx).await?;
        sqlx::query("UPDATE engine_release_activation SET active=TRUE,activated_at=clock_timestamp() WHERE singleton=TRUE")
        .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn get_current_await(
        &self,
        tenant: &TenantId,
        instance: InstanceId,
        block: &BlockId,
    ) -> Result<Option<orch8_types::await_record::AwaitRecord>, StorageError> {
        await_records::current(self, tenant, instance, block).await
    }

    async fn subscribe_scheduler_wakes(
        &self,
    ) -> Result<Option<Box<dyn crate::scheduler_wake::SchedulerWakeSubscription>>, StorageError>
    {
        crate::scheduler_wake::subscribe_postgres(&self.pool)
            .await
            .map(Some)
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
        Ok(sqlx::query_scalar(
            "SELECT migration_id FROM readonly_instance_history WHERE instance_id=$1",
        )
        .bind(instance.into_uuid())
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn create_instance(&self, instance: &TaskInstance) -> Result<(), StorageError> {
        use super::instances::INSTANCE_INSERT_SQL;
        use super::instances::bind_instance_insert;

        let store = self;
        let inst = instance;

        let context = super::json_encoding::encode_context(&inst.context)?;
        bind_instance_insert(sqlx::query(INSTANCE_INSERT_SQL), inst, &context)
            .execute(&store.pool)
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
        let context = super::json_encoding::encode_context(&child.context)?;
        super::instances::bind_instance_insert(
            sqlx::query(super::instances::INSTANCE_INSERT_SQL),
            child,
            &context,
        )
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
        let locked: Option<uuid::Uuid> =
            sqlx::query_scalar("SELECT id FROM task_instances WHERE id=$1 FOR UPDATE")
                .bind(child_id.into_uuid())
                .fetch_optional(&mut *tx)
                .await?;
        if locked.is_none() {
            tx.rollback().await?;
            return Ok(Some(crate::ChildAdoption::Ineligible));
        }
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
            super::instances::reset_run_on(&mut tx, child_id, &uuid::Uuid::now_v7().to_string())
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
        use super::instances::ACTIVE_COUNT_BOUNDED_SQL;
        use super::instances::INSTANCE_INSERT_SQL;
        use super::instances::bind_instance_insert;

        let store = self;
        let inst = instance;
        let max_active = max_active_instances;

        let mut transaction = store.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,1))")
            .bind(inst.tenant_id.as_str())
            .execute(&mut *transaction)
            .await?;
        // Count at most `max_active` rows (L4-06): the verdict only needs
        // "is active >= max_active", so the index-only scan under the tenant
        // lock is O(min(active, limit)) instead of O(active).
        let active: i64 = sqlx::query_scalar(ACTIVE_COUNT_BOUNDED_SQL)
            .bind(inst.tenant_id.as_str())
            .bind(i64::try_from(max_active).unwrap_or(i64::MAX))
            .fetch_one(&mut *transaction)
            .await?;
        if u64::try_from(active).unwrap_or(u64::MAX) >= max_active {
            return Err(StorageError::QuotaExceeded(
                "active-instance entitlement exhausted".into(),
            ));
        }
        let context = super::json_encoding::encode_context(&inst.context)?;
        bind_instance_insert(sqlx::query(INSTANCE_INSERT_SQL), inst, &context)
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn create_instances_batch(
        &self,
        instances: &[TaskInstance],
    ) -> Result<u64, StorageError> {
        use super::instances::insert_batch_tx;

        let store = self;

        if instances.is_empty() {
            return Ok(0);
        }

        let mut tx = store.pool.begin().await?;
        let count = insert_batch_tx(&mut tx, instances).await?;
        tx.commit().await?;
        Ok(count)
    }

    async fn create_instances_batch_admitted(
        &self,
        instances: &[TaskInstance],
        limits: &std::collections::HashMap<TenantId, u64>,
    ) -> Result<u64, StorageError> {
        use super::instances::ACTIVE_COUNT_BOUNDED_SQL;
        use super::instances::insert_batch_tx;

        let store = self;

        if instances.is_empty() {
            return Ok(0);
        }
        let mut transaction = store.pool.begin().await?;
        let mut requested = HashMap::<orch8_types::ids::TenantId, u64>::new();
        for instance in instances {
            *requested.entry(instance.tenant_id.clone()).or_default() += 1;
        }
        let mut tenants = requested.keys().cloned().collect::<Vec<_>>();
        tenants.sort_by(|left, right| left.as_str().cmp(right.as_str()));
        for tenant in &tenants {
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,1))")
                .bind(tenant.as_str())
                .execute(&mut *transaction)
                .await?;
        }
        for tenant in &tenants {
            let requested = requested.get(tenant).copied().unwrap_or(0);
            let limit = limits.get(tenant).copied().unwrap_or(0);
            // The verdict is `active + requested > limit`; counting `limit + 1`
            // rows is enough to decide it (L4-06).
            let active: i64 = sqlx::query_scalar(ACTIVE_COUNT_BOUNDED_SQL)
                .bind(tenant.as_str())
                .bind(i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX))
                .fetch_one(&mut *transaction)
                .await?;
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
        let count = insert_batch_tx(&mut transaction, instances).await?;
        transaction.commit().await?;
        Ok(count)
    }

    async fn create_prepared_instances(
        &self,
        instances: &[crate::externalizing::PreparedInstance],
    ) -> Result<u64, StorageError> {
        use super::instances::insert_externalized_row;
        use orch8_types::instance::InstanceState;
        let store = self;
        let prepared = instances;

        if prepared.is_empty() {
            return Ok(0);
        }

        let mut serialized_contexts = Vec::with_capacity(prepared.len());
        let mut serialized_budgets = Vec::with_capacity(prepared.len());
        for entry in prepared {
            serialized_contexts.push(super::json_encoding::encode_context(
                &entry.instance.context,
            )?);
            serialized_budgets.push(
                entry
                    .instance
                    .budget
                    .as_ref()
                    .map(serde_json::to_value)
                    .transpose()?,
            );
        }

        let mut tx = store.pool.begin().await?;
        let mut count = 0u64;

        // Step 1: bulk-insert task_instances first so the FK on
        // externalized_state.instance_id is satisfied before children land.
        let mut context_chunks = serialized_contexts.chunks(500);
        let mut budget_chunks = serialized_budgets.chunks(500);
        for chunk in prepared.chunks(500) {
            let ctx_chunk = context_chunks.next().unwrap_or(&[]);
            let budget_chunk = budget_chunks.next().unwrap_or(&[]);
            let mut qb = sqlx::QueryBuilder::new(
                r"INSERT INTO task_instances
                (id, sequence_id, tenant_id, namespace, state, next_fire_at,
                 priority, timezone, metadata, context,
                 concurrency_key, max_concurrency, idempotency_key,
                 session_id, parent_instance_id, budget,
                 created_at, updated_at, sub_tenant, claimed_at) ",
            );
            let mut idx = 0usize;
            qb.push_values(chunk, |mut b, entry| {
                let inst = &entry.instance;
                let context = &ctx_chunk[idx];
                let budget = &budget_chunk[idx];
                idx += 1;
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
                    .push_bind(budget)
                    .push_bind(inst.created_at)
                    .push_bind(inst.updated_at)
                    .push_bind(inst.sub_tenant.as_deref())
                    .push_bind(
                        matches!(inst.state, InstanceState::Running | InstanceState::Waiting)
                            .then_some(inst.updated_at),
                    );
            });
            let result = qb.build().execute(&mut *tx).await?;
            count += result.rows_affected();
        }

        // Step 2: persist every externalized payload across every instance.
        for entry in prepared {
            for (ref_key, payload) in &entry.payloads {
                insert_externalized_row(&mut tx, entry.instance.id, ref_key, payload).await?;
            }
        }

        tx.commit().await?;
        Ok(count)
    }

    async fn update_prepared_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        payloads: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        use super::instances::insert_externalized_row;
        let store = self;

        let ctx_json = super::json_encoding::encode_context(context)?;

        let mut tx = store.pool.begin().await?;

        // Step 1: persist each externalized payload inside the transaction.
        for (ref_key, payload) in payloads {
            insert_externalized_row(&mut tx, id, ref_key, payload).await?;
        }

        // Step 2: flip the instance context to the marker-swapped form.
        sqlx::query("UPDATE task_instances SET context = $2, updated_at = NOW() WHERE id = $1")
            .bind(id.into_uuid())
            .bind(&ctx_json)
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
            storage.pool.begin().await?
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

        let store = self;

        let mut inst_clone = instance.clone();
        crate::externalizing::escape_literals(&mut inst_clone.context.data);
        let refs = crate::externalizing::externalize_fields(
            &mut inst_clone.context.data,
            &instance.id.into_uuid().to_string(),
            threshold_bytes,
        );
        let context_json = super::json_encoding::encode_context(&inst_clone.context)?;

        let mut tx = store.pool.begin().await?;

        // Parent first: the FK on externalized_state.instance_id is IMMEDIATE in
        // Postgres, so the task_instances row must exist before its children.
        bind_instance_insert(sqlx::query(INSTANCE_INSERT_SQL), &inst_clone, &context_json)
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

        // Materialise the marker-swapped clones + per-instance refs up front so
        // the transaction body is linear and allocation-free mid-flight.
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
        use super::instances::COORDINATION_ALLOWED;

        let store = self;

        let row = sqlx::query_as::<_, InstanceRow>(sqlx::AssertSqlSafe(format!(
        "SELECT target.* FROM task_instances target JOIN task_instances caller ON caller.id = $1
         WHERE target.id = $3 AND {COORDINATION_ALLOWED}"
    )))
        .bind(caller.into_uuid())
        .bind(tenant.as_str())
        .bind(target.into_uuid())
        .fetch_optional(&store.pool)
        .await?;
        row.map(InstanceRow::into_instance).transpose()
    }

    async fn get_mobile_instance(
        &self,
        access: &crate::MobileInstanceAccess,
        id: InstanceId,
    ) -> Result<Option<TaskInstance>, StorageError> {
        use super::mobile_access::require_legacy;

        let storage = self;

        require_legacy(access)?;
        let row = sqlx::query_as::<_, InstanceRow>(
            "SELECT i.* FROM task_instances i WHERE i.id=$1 AND i.tenant_id='mobile'",
        )
        .bind(id.into_uuid())
        .fetch_optional(&storage.pool)
        .await?;
        row.map(InstanceRow::into_instance).transpose()
    }
    async fn cancel_mobile_instance(
        &self,
        access: &crate::MobileInstanceAccess,
        id: InstanceId,
    ) -> Result<Option<InstanceState>, StorageError> {
        use super::mobile_access::require_legacy;

        let storage = self;

        require_legacy(access)?;
        let mut transaction = storage.pool.begin().await?;
        let state: Option<String> = sqlx::query_scalar(
            "SELECT state FROM task_instances WHERE id=$1 AND tenant_id='mobile' FOR UPDATE",
        )
        .bind(id.into_uuid())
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
        sqlx::query("UPDATE task_instances SET state='cancelled',claimed_at=NULL,next_fire_at=NULL,updated_at=$2 WHERE id=$1")
        .bind(id.into_uuid()).bind(chrono::Utc::now()).execute(&mut *transaction).await?;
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
        use super::mobile_access::require_legacy;

        let storage = self;

        require_legacy(access)?;
        let step = crate::mobile_access::completion_step(signal)?;
        let context_json = super::json_encoding::encode_context(context)?;
        let mut transaction = storage.pool.begin().await?;
        let target: Option<uuid::Uuid> = sqlx::query_scalar(
        "SELECT i.id FROM task_instances i WHERE i.id=$1 AND i.tenant_id='mobile' AND i.state='waiting'
         AND i.updated_at=$2 AND (
           (NOT EXISTS(SELECT 1 FROM execution_tree n WHERE n.instance_id=i.id) AND i.context->'runtime'->>'current_step'=$3)
           OR EXISTS(SELECT 1 FROM execution_tree n WHERE n.instance_id=i.id AND n.block_type='step' AND n.state='waiting' AND n.block_id=$3)
         ) FOR UPDATE",
    )
    .bind(signal.instance_id.into_uuid())
    .bind(expected_updated_at)
    .bind(step)
    .fetch_optional(&mut *transaction)
    .await?;
        if target.is_none() {
            return Ok(false);
        }
        let now = chrono::Utc::now();
        sqlx::query("UPDATE task_instances SET context=$2,state='scheduled',claimed_at=NULL,next_fire_at=$3,updated_at=$3 WHERE id=$1")
        .bind(signal.instance_id.into_uuid()).bind(context_json).bind(now)
        .execute(&mut *transaction).await?;
        let signal_type = signal.signal_type.to_string();
        super::signals::bind_signal_insert(
            sqlx::query(super::signals::SIGNAL_INSERT_SQL),
            signal,
            &signal_type,
        )
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(true)
    }

    async fn get_instance(&self, id: InstanceId) -> Result<Option<TaskInstance>, StorageError> {
        use super::instances::get_on;

        let store = self;

        let mut conn = store.pool.acquire().await?;
        get_on(&mut conn, id).await
    }

    async fn claim_due_instances(
        &self,
        now: DateTime<Utc>,
        limit: u32,
        max_per_tenant: u32,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        use super::instances::filter_by_concurrency_pg;
        use super::instances::next_claim_timestamp;

        let store = self;

        let mut tx = store.pool.begin().await?;

        // Step 1: SELECT candidates with FOR UPDATE SKIP LOCKED (locks the rows
        // but doesn't change state yet).
        //
        // Two nuances this query must handle that the previous shape got wrong:
        //
        //   (a) `next_fire_at IS NULL` — scheduled rows with no explicit fire time
        //       are due *now*. SQLite's `claim_due` already treats them this way;
        //       without the NULL branch here, null-fire rows starve forever on PG.
        //   (b) `FOR UPDATE SKIP LOCKED` cannot legally live inside a subselect
        //       that also contains a window function (`ROW_NUMBER() OVER ...`) —
        //       PostgreSQL rejects locking clauses in contexts where "returned
        //       rows cannot be clearly identified with individual table rows",
        //       which includes WINDOW. The old combined shape was undefined
        //       behaviour at best. We now lock base rows in a CTE and rank them
        //       in the outer query. We over-select (`limit * max_per_tenant`) so
        //       that per-tenant capping doesn't starve the caller when the lock
        //       pool is monopolised by one tenant's backlog.
        let candidate_rows = if max_per_tenant > 0 {
            // Over-select cap: we need enough locked rows to survive `rn <= $3`
            // trimming and still return up to `$2` distinct-tenant rows. Saturating
            // multiply protects against u32 overflow on pathological limits.
            let overselect = i64::from(limit).saturating_mul(i64::from(max_per_tenant));
            sqlx::query_as::<_, InstanceRow>(
            r"
            WITH locked AS (
                SELECT id, tenant_id, priority, next_fire_at
                FROM task_instances
                WHERE (next_fire_at IS NULL OR next_fire_at <= $1)
                  AND state = 'scheduled' AND NOT EXISTS (SELECT 1 FROM delegation_proxy_instances relay WHERE relay.instance_id=task_instances.id) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=task_instances.id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=task_instances.id AND cut.state IN ('captured','sealed'))
                ORDER BY priority DESC, next_fire_at ASC NULLS FIRST
                LIMIT $4
                FOR UPDATE SKIP LOCKED
            ), ranked AS (
                SELECT id, tenant_id, priority, next_fire_at,
                       ROW_NUMBER() OVER (
                           PARTITION BY tenant_id
                           ORDER BY priority DESC, next_fire_at ASC NULLS FIRST
                       ) AS rn
                FROM locked
            ), winners AS (
                SELECT id
                FROM ranked
                WHERE rn <= $3
                ORDER BY priority DESC, next_fire_at ASC NULLS FIRST
                LIMIT $2
            )
            SELECT task_instances.*
            FROM task_instances
            JOIN winners USING (id)
            ORDER BY task_instances.priority DESC,
                     task_instances.next_fire_at ASC NULLS FIRST
            ",
        )
        .bind(now)
        .bind(i64::from(limit))
        .bind(i64::from(max_per_tenant))
        .bind(overselect)
        .fetch_all(&mut *tx)
        .await?
        } else {
            sqlx::query_as::<_, InstanceRow>(
            r"
            SELECT * FROM task_instances
            WHERE (next_fire_at IS NULL OR next_fire_at <= $1)
              AND state = 'scheduled' AND NOT EXISTS (SELECT 1 FROM delegation_proxy_instances relay WHERE relay.instance_id=task_instances.id) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=task_instances.id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=task_instances.id AND cut.state IN ('captured','sealed'))
            ORDER BY priority DESC, next_fire_at ASC NULLS FIRST
            LIMIT $2
            FOR UPDATE SKIP LOCKED
            ",
        )
        .bind(now)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?
        };

        let previous_claim = candidate_rows.iter().filter_map(|row| row.claimed_at).max();
        let claim_at = next_claim_timestamp(&mut tx, previous_claim).await?;
        let all_candidates: Vec<TaskInstance> = candidate_rows
            .into_iter()
            .map(InstanceRow::into_instance)
            .collect::<Result<Vec<_>, _>>()?;

        if all_candidates.is_empty() {
            tx.commit().await?;
            return Ok(Vec::new());
        }

        // Step 2: Filter by concurrency limits within the transaction.
        let instances = filter_by_concurrency_pg(&mut tx, all_candidates).await?;

        if !instances.is_empty() {
            // Step 3: Only update the filtered instances to Running.
            let ids: Vec<uuid::Uuid> = instances.iter().map(|i| i.id.into_uuid()).collect();
            sqlx::query(
            r"UPDATE task_instances SET state = 'running', updated_at = $1, claimed_at = $1 WHERE id = ANY($2)",
        )
        .bind(claim_at)
        .bind(&ids)
        .execute(&mut *tx)
        .await?;
        }

        tx.commit().await?;

        // Return instances with state updated to Running. `updated_at` carries
        // the claim token the lease heartbeat is fenced on.
        Ok(instances
            .into_iter()
            .map(|mut i| {
                i.state = InstanceState::Running;
                i.updated_at = claim_at;
                i.claimed_at = Some(claim_at);
                i
            })
            .collect())
    }

    async fn has_due_higher_priority(
        &self,
        now: chrono::DateTime<chrono::Utc>,
        priority: orch8_types::instance::Priority,
    ) -> Result<bool, StorageError> {
        let store = self;

        sqlx::query_scalar(
        "SELECT EXISTS(
            SELECT 1 FROM task_instances
            WHERE state = 'scheduled' AND NOT EXISTS (SELECT 1 FROM delegation_proxy_instances relay WHERE relay.instance_id=task_instances.id) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=task_instances.id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=task_instances.id AND cut.state IN ('captured','sealed'))
              AND (next_fire_at IS NULL OR next_fire_at <= $1)
              AND priority > $2
        )",
    )
    .bind(now)
    .bind(priority as i16)
    .fetch_one(&store.pool)
    .await
    .map_err(Into::into)
    }

    async fn update_instance_state(
        &self,
        id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
            r"
        UPDATE task_instances
        SET state = $2, next_fire_at = $3, updated_at = NOW()
        WHERE id = $1
        ",
        )
        .bind(id.into_uuid())
        .bind(new_state.to_string())
        .bind(next_fire_at)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn batch_reschedule_instances(
        &self,
        ids: &[InstanceId],
        fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let store = self;

        if ids.is_empty() {
            return Ok(());
        }
        let uuids: Vec<uuid::Uuid> = ids.iter().map(|id| id.into_uuid()).collect();
        sqlx::query(
        "UPDATE task_instances SET state = 'scheduled', next_fire_at = $1, updated_at = NOW() WHERE id = ANY($2) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=task_instances.id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=task_instances.id AND cut.state IN ('captured','sealed'))",
    )
    .bind(fire_at)
    .bind(&uuids)
    .execute(&store.pool)
    .await?;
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

        let store = self;

        let mut conn = store.pool.acquire().await?;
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
        let store = self;

        let result = sqlx::query(
            "UPDATE task_instances SET state = $2, next_fire_at = $3, updated_at = NOW() \
         WHERE id = $1 AND state = $4 AND claimed_at = $5",
        )
        .bind(id.into_uuid())
        .bind(new_state.to_string())
        .bind(next_fire_at)
        .bind(expected_state.to_string())
        .bind(claimed_at)
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn commit_lifecycle_transition(
        &self,
        transition: crate::LifecycleTransition<'_>,
    ) -> Result<bool, StorageError> {
        use super::instances::write_lifecycle;

        let store = self;

        write_lifecycle(store, transition, true).await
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

        let store = self;

        write_lifecycle(
            store,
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

        let store = self;

        write_lifecycle(
            store,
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

    async fn update_instance_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
    ) -> Result<(), StorageError> {
        let store = self;

        let ctx_json = super::json_encoding::encode_context(context)?;
        sqlx::query("UPDATE task_instances SET context = $2, updated_at = NOW() WHERE id = $1")
            .bind(id.into_uuid())
            .bind(&ctx_json)
            .execute(&store.pool)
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

        let store = self;

        let mut conn = store.pool.acquire().await?;
        update_context_cas_on(&mut conn, id, context, expected_updated_at).await
    }

    async fn ensure_instance_run_started(
        &self,
        id: InstanceId,
        run_id: &str,
        started_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        use super::instances::ensure_run_started_on;

        let store = self;

        let mut conn = store.pool.acquire().await?;
        ensure_run_started_on(&mut conn, id, run_id, started_at).await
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
        super::instances::ensure_run_started_on(&mut tx, id, run_id, started_at).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn reset_instance_run(&self, id: InstanceId, run_id: &str) -> Result<(), StorageError> {
        use super::instances::reset_run_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
        reset_run_on(&mut tx, id, run_id).await?;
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
        let store = self;

        let new_total: Option<i64> = sqlx::query_scalar(
            "UPDATE task_instances \
         SET context = jsonb_set(context, ARRAY['runtime', 'total_steps_executed'], \
             to_jsonb(COALESCE((context #>> '{runtime,total_steps_executed}')::int, 0) + 1)), \
             updated_at = NOW() \
         WHERE id = $1 \
         RETURNING (context #>> '{runtime,total_steps_executed}')::bigint",
        )
        .bind(id.into_uuid())
        .fetch_optional(&store.pool)
        .await?;
        Ok(new_total.map_or(0, |n| u32::try_from(n.max(0)).unwrap_or(u32::MAX)))
    }

    async fn update_instance_current_step_started_at(
        &self,
        id: InstanceId,
        ts: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let store = self;

        let ts_json = serde_json::to_value(ts)?;
        sqlx::query(
            "UPDATE task_instances \
         SET context = jsonb_set(context, ARRAY['runtime', 'current_step_started_at'], $2), \
             updated_at = NOW() \
         WHERE id = $1",
        )
        .bind(id.into_uuid())
        .bind(ts_json)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn update_instance_context_externalized(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        threshold_bytes: u32,
    ) -> Result<(), StorageError> {
        // Clone once; any externalization mutation happens on the clone so the
        // caller's value is never silently rewritten.
        let mut ctx_clone = context.clone();
        let refs = crate::externalizing::externalize_fields(
            &mut ctx_clone.data,
            &id.to_string(),
            threshold_bytes,
        );
        self.update_prepared_context(id, &ctx_clone, &refs).await
    }

    async fn update_instance_sequence(
        &self,
        id: InstanceId,
        new_sequence_id: SequenceId,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("UPDATE task_instances SET sequence_id = $2, updated_at = NOW() WHERE id = $1")
            .bind(id.into_uuid())
            .bind(new_sequence_id.into_uuid())
            .execute(&store.pool)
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

        let store = self;

        let mut tx = store.pool.begin().await?;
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

        let store = self;

        let mut conn = store.pool.acquire().await?;
        merge_metadata_on(&mut conn, id, patch).await
    }

    async fn next_recoverable_work_at(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        use super::terminal::{RECOVERABLE_WORK_SQL, sql};

        let store = self;

        Ok(
            sqlx::query_scalar(sqlx::AssertSqlSafe(sql(RECOVERABLE_WORK_SQL)))
                .bind(now)
                .fetch_one(&store.pool)
                .await?,
        )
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
        let rows = sqlx::query("SELECT * FROM task_instances WHERE state='waiting' AND deadline_at <= $1 AND ($2::timestamptz IS NULL OR (deadline_at,id) > ($2,$3)) AND NOT EXISTS(SELECT 1 FROM delegation_proxy_instances p WHERE p.instance_id=task_instances.id) AND NOT EXISTS(SELECT 1 FROM physical_instance_retirements r WHERE r.instance_id=task_instances.id) AND NOT EXISTS(SELECT 1 FROM capsule_source_cuts c WHERE c.source_instance_id=task_instances.id AND c.state IN ('captured','sealed')) ORDER BY deadline_at,id LIMIT $4")
        .bind(now).bind(after.map(|c| c.due_at)).bind(after.map(|c| c.instance_id.into_uuid())).bind(i64::from(limit.min(1024))).fetch_all(&store.pool).await?;
        rows.into_iter()
            .map(|row| {
                use sqlx::FromRow;
                let due_at = row.try_get("deadline_at")?;
                let instance = super::rows::InstanceRow::from_row(&row)?.into_instance()?;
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

        let mut tx = store.pool.begin().await?;
        let matched = sqlx::query("SELECT id FROM task_instances WHERE id=$1 AND tenant_id=$2 AND updated_at=$3 AND state='waiting' FOR UPDATE")
        .bind(id.into_uuid()).bind(tenant.as_str()).bind(expected_updated_at).fetch_optional(&mut *tx).await?;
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
        use super::instances::apply_instance_filter;
        use super::rows::InstanceRow;
        let store = self;

        let mut qb = sqlx::QueryBuilder::new(
            r"SELECT id, sequence_id, tenant_id, namespace, state, next_fire_at,
                  priority, timezone, metadata, context,
                  concurrency_key, max_concurrency, idempotency_key,
                  session_id, parent_instance_id, budget, created_at, updated_at, claimed_at, sub_tenant
           FROM task_instances WHERE 1=1",
        );
        apply_instance_filter(&mut qb, filter);
        if pagination.sort_ascending {
            qb.push(" ORDER BY updated_at ASC, id ASC");
        } else {
            qb.push(" ORDER BY updated_at DESC, id DESC");
        }
        qb.push(" LIMIT ")
            .push_bind(i64::from(pagination.limit.min(1000)));
        qb.push(" OFFSET ")
            .push_bind(i64::try_from(pagination.offset).unwrap_or(i64::MAX));

        let rows = qb
            .build_query_as::<InstanceRow>()
            .fetch_all(&store.pool)
            .await?;

        rows.into_iter()
            .map(InstanceRow::into_instance)
            .collect::<Result<Vec<_>, _>>()
    }

    async fn list_instances_keyset(
        &self,
        filter: &InstanceFilter,
        before: Option<InstanceId>,
        limit: u32,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        use super::instances::apply_instance_filter;

        let store = self;

        let mut qb = sqlx::QueryBuilder::new(
            r"SELECT id, sequence_id, tenant_id, namespace, state, next_fire_at,
                  priority, timezone, metadata, context,
                  concurrency_key, max_concurrency, idempotency_key,
                  session_id, parent_instance_id, budget, created_at, updated_at, claimed_at, sub_tenant
           FROM task_instances WHERE 1=1",
        );
        apply_instance_filter(&mut qb, filter);
        if let Some(before) = before {
            qb.push(" AND id < ").push_bind(before.into_uuid());
        }
        qb.push(" ORDER BY id DESC LIMIT ")
            .push_bind(i64::from(limit.min(1000)));
        let rows = qb
            .build_query_as::<InstanceRow>()
            .fetch_all(&store.pool)
            .await?;
        rows.into_iter()
            .map(InstanceRow::into_instance)
            .collect::<Result<Vec<_>, _>>()
    }

    async fn list_waiting_with_trees(
        &self,
        filter: &InstanceFilter,
        pagination: &Pagination,
    ) -> Result<Vec<(TaskInstance, Vec<ExecutionNode>)>, StorageError> {
        let store = self;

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

        // 2. Batch-fetch all execution trees in a single query instead of N+1.
        let instance_ids: Vec<uuid::Uuid> = instances.iter().map(|i| i.id.into_uuid()).collect();
        let tree_rows = sqlx::query_as::<_, super::rows::ExecutionNodeRow>(
        r"SELECT id, instance_id, block_id, parent_id, block_type, branch_index, state, started_at, completed_at
           FROM execution_tree WHERE instance_id = ANY($1) ORDER BY id",
    )
    .bind(&instance_ids)
    .fetch_all(&store.pool)
    .await?;

        // Group nodes by instance_id (grab the raw UUID before into_node consumes the row).
        let mut trees: HashMap<uuid::Uuid, Vec<orch8_types::execution::ExecutionNode>> =
            HashMap::new();
        for row in tree_rows {
            let iid = row.instance_id; // Copy the Uuid before consuming the row.
            trees.entry(iid).or_default().push(row.into_node()?);
        }

        let out = instances
            .into_iter()
            .map(|inst| {
                let tree = trees.remove(&inst.id.into_uuid()).unwrap_or_default();
                (inst, tree)
            })
            .collect();
        Ok(out)
    }

    async fn count_instances(&self, filter: &InstanceFilter) -> Result<u64, StorageError> {
        use super::instances::apply_instance_filter;

        let store = self;

        let mut qb =
            sqlx::QueryBuilder::new("SELECT COUNT(*) as count FROM task_instances WHERE 1=1");
        apply_instance_filter(&mut qb, filter);

        let row: (i64,) = qb.build_query_as().fetch_one(&store.pool).await?;
        #[allow(clippy::cast_sign_loss)]
        Ok(row.0.max(0) as u64)
    }

    async fn any_instance_in_state(&self, state: InstanceState) -> Result<bool, StorageError> {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM task_instances WHERE state = $1)")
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
        use super::instances::bulk_update_in_batches;

        let store = self;

        bulk_update_in_batches(
            filter,
            None,
            |qb| {
                qb.push("UPDATE task_instances SET state = ");
                qb.push_bind(new_state.to_string());
                qb.push(", updated_at = NOW()");
            },
            store,
        )
        .await
    }

    async fn bulk_reschedule(
        &self,
        filter: &InstanceFilter,
        offset_secs: i64,
    ) -> Result<u64, StorageError> {
        use super::instances::bulk_update_in_batches;

        let store = self;

        // Perf#8: bind offset_secs as i64 and multiply by INTERVAL '1 second'
        // so we don't round-trip through f64. `make_interval(secs => ...)` accepts
        // only `double precision`, which silently truncates i64 values past 2^53 —
        // not a practical concern for seconds, but binding the native type is
        // simpler to reason about than an annotated precision-loss cast.
        bulk_update_in_batches(
            filter,
            Some("state = 'scheduled'"),
            |qb| {
                qb.push(
                "UPDATE task_instances SET next_fire_at = next_fire_at + (INTERVAL '1 second' * ",
            );
                qb.push_bind(offset_secs);
                qb.push("), updated_at = NOW()");
            },
            store,
        )
        .await
    }

    async fn find_by_idempotency_key(
        &self,
        tenant_id: &TenantId,
        idempotency_key: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let store = self;

        let row = sqlx::query_as::<_, InstanceRow>(
        r"SELECT id, sequence_id, tenant_id, namespace, state, next_fire_at,
                  priority, timezone, metadata, context,
                  concurrency_key, max_concurrency, idempotency_key,
                  session_id, parent_instance_id, budget, created_at, updated_at, claimed_at, sub_tenant
           FROM task_instances
           WHERE tenant_id = $1 AND idempotency_key = $2",
    )
    .bind(tenant_id.as_str())
    .bind(idempotency_key)
    .fetch_optional(&store.pool)
    .await?;
        row.map(InstanceRow::into_instance).transpose()
    }

    async fn count_running_by_concurrency_key(
        &self,
        tenant_id: &str,
        concurrency_key: &str,
    ) -> Result<i64, StorageError> {
        let store = self;

        let row: (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM task_instances \
         WHERE tenant_id = $1 AND concurrency_key = $2 AND state = 'running'",
        )
        .bind(tenant_id)
        .bind(concurrency_key)
        .fetch_one(&store.pool)
        .await?;
        Ok(row.0)
    }

    async fn count_running_by_concurrency_keys(
        &self,
        keys: &[(&str, &str)],
    ) -> Result<std::collections::HashMap<(String, String), i64>, StorageError> {
        let store = self;

        if keys.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let (tenants, key_names): (Vec<&str>, Vec<&str>) = keys.iter().copied().unzip();
        let rows: Vec<(String, String, i64)> = sqlx::query_as(
            "SELECT tenant_id, concurrency_key, COUNT(*) FROM task_instances \
         WHERE (tenant_id, concurrency_key) IN (SELECT * FROM UNNEST($1::text[], $2::text[])) \
           AND state = 'running' \
         GROUP BY tenant_id, concurrency_key",
        )
        .bind(&tenants)
        .bind(&key_names)
        .fetch_all(&store.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(tenant, key, count)| ((tenant, key), count))
            .collect())
    }

    async fn concurrency_position(
        &self,
        instance_id: InstanceId,
        concurrency_key: &str,
    ) -> Result<i64, StorageError> {
        let store = self;

        // Order by `(created_at, id)`. Instance IDs are UUIDv7 so the 48-bit
        // timestamp prefix already gives us FIFO on `id` alone at millisecond
        // granularity — but within the same millisecond v7 falls back to 74
        // random bits, and three rapid HTTP creates comfortably land in the
        // same ms. The `created_at` leading column plus `id` tiebreaker keeps
        // position-1 assignment deterministic across ties so a same-ms newer
        // instance can't sneak ahead of an already-running older one and
        // exceed max_concurrency.
        let row: (i64,) = sqlx::query_as(
            r"SELECT COUNT(*) FROM task_instances t
          JOIN task_instances me ON me.id = $2
          WHERE t.tenant_id = me.tenant_id
            AND t.concurrency_key = $1 AND t.state = 'running'
            AND (t.created_at, t.id) <= (me.created_at, me.id)",
        )
        .bind(concurrency_key)
        .bind(instance_id.into_uuid())
        .fetch_one(&store.pool)
        .await?;
        Ok(row.0)
    }

    async fn recover_stale_instances(
        &self,
        stale_threshold: Duration,
    ) -> Result<u64, StorageError> {
        let store = self;

        let threshold_secs = stale_threshold.as_secs_f64();
        // `running` only — never `waiting`. Parked waiters (human-review gates,
        // wait-for-event) have no heartbeat, so a lease-age sweep cannot tell a
        // legitimately parked gate from a wedged worker: every pass reclaimed
        // them, churning claim → re-park transitions and an audit row per park.
        // A waiting instance's liveness contract is the deadline/timeout sweep
        // (`process_waiting_deadlines`), not the lease.
        //
        // `next_fire_at` is still reset for the running scope: a wedged instance
        // may carry a far-future fire time from before it stalled, and claim_due
        // would otherwise leave it unclaimed until that time naturally arrives.
        let result = sqlx::query(
            r"
        UPDATE task_instances
        SET state = 'scheduled', next_fire_at = NOW(), updated_at = NOW(), claimed_at = NULL
        WHERE state = 'running'
          AND updated_at < NOW() - make_interval(secs => $1::double precision)
        ",
        )
        .bind(threshold_secs)
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected())
    }

    async fn verify_instance_claim(
        &self,
        instance_id: InstanceId,
        tenant_id: &TenantId,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM task_instances WHERE id=$1 AND tenant_id=$2 AND state='running' AND claimed_at=$3 AND NOT EXISTS (SELECT 1 FROM delegation_proxy_instances relay WHERE relay.instance_id=task_instances.id))")
        .bind(instance_id.into_uuid()).bind(tenant_id.as_str()).bind(claimed_at)
        .fetch_one(&self.pool).await.map_err(Into::into)
    }

    async fn heartbeat_instance(
        &self,
        instance_id: InstanceId,
        claimed_at: DateTime<Utc>,
    ) -> Result<crate::InstanceLease, StorageError> {
        let store = self;

        // One round trip: renew the lease only while the row still carries this
        // claim's token, and report whether the token is still ours. The
        // subselect reads the pre-update snapshot, but the UPDATE never changes
        // `claimed_at`, so it reflects the current owner either way. A NULL
        // result (row deleted, or token cleared by the reaper) is a lost lease.
        let owned: Option<bool> = sqlx::query_scalar(
            r"
        WITH renewed AS (
            UPDATE task_instances SET updated_at = NOW()
            WHERE id = $1 AND state IN ('running', 'waiting') AND claimed_at = $2
            RETURNING 1
        )
        SELECT (SELECT claimed_at = $2 FROM task_instances WHERE id = $1)
        ",
        )
        .bind(instance_id.into_uuid())
        .bind(claimed_at)
        .fetch_one(&store.pool)
        .await?;
        Ok(if owned == Some(true) {
            crate::InstanceLease::Held
        } else {
            crate::InstanceLease::Lost
        })
    }

    async fn get_child_instances(
        &self,
        parent_instance_id: InstanceId,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        let store = self;

        let rows = sqlx::query_as::<_, InstanceRow>(
        r"SELECT id, sequence_id, tenant_id, namespace, state, next_fire_at,
                  priority, timezone, metadata, context,
                  concurrency_key, max_concurrency, idempotency_key,
                  session_id, parent_instance_id, budget, created_at, updated_at, claimed_at, sub_tenant
           FROM task_instances WHERE parent_instance_id = $1 ORDER BY created_at, id",
    )
    .bind(parent_instance_id.into_uuid())
    .fetch_all(&store.pool)
    .await?;
        rows.into_iter().map(InstanceRow::into_instance).collect()
    }

    async fn get_child_for_activation(
        &self,
        parent_instance_id: InstanceId,
        block_id: &str,
        activation: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let store = self;
        let parent = parent_instance_id;
        let block = block_id;

        let row = sqlx::query_as::<_, InstanceRow>(crate::child_lookup::POSTGRES)
            .bind(parent.into_uuid())
            .bind(block)
            .bind(activation)
            .fetch_optional(&store.pool)
            .await?;
        row.map(InstanceRow::into_instance).transpose()
    }

    async fn get_child_for_adoption(
        &self,
        parent_instance_id: InstanceId,
        block_id: &str,
        activation_suffix: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let store = self;
        let parent = parent_instance_id;
        let block = block_id;
        let suffix = activation_suffix;

        let row = sqlx::query_as::<_, InstanceRow>(crate::child_adoption::POSTGRES)
            .bind(parent.into_uuid())
            .bind(block)
            .bind(suffix)
            .fetch_optional(&store.pool)
            .await?;
        row.map(InstanceRow::into_instance).transpose()
    }

    async fn list_orphaned_children(&self, limit: u32) -> Result<Vec<InstanceId>, StorageError> {
        let store = self;

        let rows: Vec<uuid::Uuid> = sqlx::query_scalar(
            r"SELECT c.id FROM task_instances c
           WHERE c.state IN ('scheduled', 'running', 'waiting', 'paused')
             AND c.parent_instance_id IS NOT NULL
             AND EXISTS (
                 SELECT 1 FROM task_instances p
                 WHERE p.id = c.parent_instance_id
                   AND p.state IN ('failed', 'cancelled'))
           LIMIT $1",
        )
        .bind(i64::from(limit))
        .fetch_all(&store.pool)
        .await?;
        Ok(rows.into_iter().map(InstanceId::from_uuid).collect())
    }

    async fn inject_blocks(
        &self,
        instance_id: InstanceId,
        blocks_json: &serde_json::Value,
    ) -> Result<(), StorageError> {
        let store = self;

        // Store injected blocks in instance metadata under `_injected_blocks`.
        sqlx::query(
        r"UPDATE task_instances
          SET metadata = jsonb_set(
              CASE WHEN metadata IS NULL OR metadata = 'null'::jsonb THEN '{}'::jsonb ELSE metadata END,
              '{_injected_blocks}',
              COALESCE(
                  CASE WHEN metadata IS NULL OR metadata = 'null'::jsonb THEN NULL ELSE metadata->'_injected_blocks' END,
                  '[]'::jsonb
              ) || $2),
              updated_at = NOW()
          WHERE id = $1",
    )
    .bind(instance_id.into_uuid())
    .bind(blocks_json)
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn inject_blocks_at_position(
        &self,
        instance_id: InstanceId,
        new_blocks_json: &serde_json::Value,
        position: Option<usize>,
    ) -> Result<serde_json::Value, StorageError> {
        let store = self;

        let mut tx = store.pool.begin().await?;

        let final_value = if let Some(pos) = position {
            // Lock the instance row for the duration of this transaction so a
            // concurrent inject_blocks_at_position call cannot observe the same
            // pre-image and clobber our write.
            let row: Option<(Option<serde_json::Value>,)> = sqlx::query_as(
                "SELECT metadata->'_injected_blocks' FROM task_instances WHERE id = $1 FOR UPDATE",
            )
            .bind(instance_id.into_uuid())
            .fetch_optional(&mut *tx)
            .await?;

            let existing = row.and_then(|(v,)| v).filter(|v| !v.is_null());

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
        r"UPDATE task_instances
          SET metadata = jsonb_set(
              CASE WHEN metadata IS NULL OR metadata = 'null'::jsonb THEN '{}'::jsonb ELSE metadata END,
              '{_injected_blocks}',
              $2),
              updated_at = NOW()
          WHERE id = $1",
    )
    .bind(instance_id.into_uuid())
    .bind(&final_value)
    .execute(&mut *tx)
    .await?;

        tx.commit().await?;
        Ok(final_value)
    }

    async fn get_injected_blocks(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        let store = self;

        let row: Option<(Option<serde_json::Value>,)> =
            sqlx::query_as("SELECT metadata->'_injected_blocks' FROM task_instances WHERE id = $1")
                .bind(instance_id.into_uuid())
                .fetch_optional(&store.pool)
                .await?;
        Ok(row.and_then(|(v,)| v).filter(|v| !v.is_null()))
    }

    async fn record_or_get_emit_dedupe(
        &self,
        scope: &crate::DedupeScope,
        key: &str,
        candidate_child: InstanceId,
    ) -> Result<crate::EmitDedupeOutcome, StorageError> {
        let store = self;

        let scope_kind = scope.kind();
        let scope_value = scope.value();

        let inserted: Option<(uuid::Uuid,)> = sqlx::query_as(
            r"INSERT INTO emit_event_dedupe (scope_kind, scope_value, dedupe_key, child_instance_id)
          VALUES ($1, $2, $3, $4)
          ON CONFLICT (scope_kind, scope_value, dedupe_key) DO NOTHING
          RETURNING child_instance_id",
        )
        .bind(scope_kind)
        .bind(&scope_value)
        .bind(key)
        .bind(candidate_child.into_uuid())
        .fetch_optional(&store.pool)
        .await?;

        if inserted.is_some() {
            return Ok(crate::EmitDedupeOutcome::Inserted);
        }

        let (existing,): (uuid::Uuid,) = sqlx::query_as(
            r"SELECT child_instance_id FROM emit_event_dedupe
          WHERE scope_kind = $1 AND scope_value = $2 AND dedupe_key = $3",
        )
        .bind(scope_kind)
        .bind(&scope_value)
        .bind(key)
        .fetch_one(&store.pool)
        .await?;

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
        let store = self;

        let scope_kind = scope.kind();
        let scope_value = scope.value();

        let context = super::json_encoding::encode_context(&instance.context)?;
        let mut tx = store.pool.begin().await?;

        // Insert the child instance FIRST so the FK on emit_event_dedupe
        // (fk_emit_dedupe_child_instance, migration 031) is satisfied.
        super::instances::bind_instance_insert(
            sqlx::query(super::instances::INSTANCE_INSERT_SQL),
            instance,
            &context,
        )
        .execute(&mut *tx)
        .await?;

        let inserted: Option<(uuid::Uuid,)> = sqlx::query_as(
            r"INSERT INTO emit_event_dedupe (scope_kind, scope_value, dedupe_key, child_instance_id)
          VALUES ($1, $2, $3, $4)
          ON CONFLICT (scope_kind, scope_value, dedupe_key) DO NOTHING
          RETURNING child_instance_id",
        )
        .bind(scope_kind)
        .bind(&scope_value)
        .bind(key)
        .bind(instance.id.into_uuid())
        .fetch_optional(&mut *tx)
        .await?;

        if inserted.is_some() {
            tx.commit().await?;
            return Ok(crate::EmitDedupeOutcome::Inserted);
        }

        // Key already taken — rollback the unnecessary child instance, then
        // look up the existing child id outside the transaction.
        tx.rollback().await?;

        let (existing,): (uuid::Uuid,) = sqlx::query_as(
            r"SELECT child_instance_id FROM emit_event_dedupe
          WHERE scope_kind = $1 AND scope_value = $2 AND dedupe_key = $3",
        )
        .bind(scope_kind)
        .bind(&scope_value)
        .bind(key)
        .fetch_one(&store.pool)
        .await?;
        Ok(crate::EmitDedupeOutcome::AlreadyExists(
            InstanceId::from_uuid(existing),
        ))
    }

    async fn delete_expired_emit_event_dedupe(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        let store = self;

        let result = sqlx::query(
            r"DELETE FROM emit_event_dedupe
          WHERE (scope_kind, scope_value, dedupe_key) IN (
              SELECT scope_kind, scope_value, dedupe_key FROM emit_event_dedupe
              WHERE created_at < $1
              ORDER BY created_at ASC
              LIMIT $2
              FOR UPDATE SKIP LOCKED
          )",
        )
        .bind(older_than)
        .bind(i64::from(limit))
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected())
    }

    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        externalized::batch_save(self, instance_id, entries).await
    }
}
