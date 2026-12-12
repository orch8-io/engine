//! Native sqlite implementation of `SchedulingStore`.

use super::SqliteStorage;
use super::helpers::begin_immediate;
use super::helpers::row_to_cron;
use super::helpers::ts;

use super::async_trait;
use super::cron;
use chrono::DateTime;
use chrono::Utc;

use orch8_types::cron::CronSchedule;
use orch8_types::error::StorageError;
use orch8_types::ids::InstanceId;
use orch8_types::ids::ResourceKey;
use orch8_types::ids::TenantId;
use orch8_types::placement::PlacementPolicies;

use orch8_types::placement::RateBudgetChange;
use orch8_types::placement::RateBudgetCheck;
use orch8_types::placement::take_token;
use orch8_types::rate_limit::RateLimit;
use orch8_types::rate_limit::RateLimitCheck;
use sqlx::AssertSqlSafe;
use uuid::Uuid;

#[async_trait]
impl crate::SchedulingStore for SqliteStorage {
    // === Cron Schedules ===

    async fn create_cron_schedule(&self, schedule: &CronSchedule) -> Result<(), StorageError> {
        use super::cron::create_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        create_on(&mut conn, schedule).await
    }

    async fn import_cron_migration(
        &self,
        snapshot: &orch8_types::cron::CronMigrationSnapshot,
        schedule: &CronSchedule,
        epoch: i64,
        digest: &str,
    ) -> Result<(), StorageError> {
        use super::cron::create_on;

        let storage = self;

        let mut tx = begin_immediate(&storage.pool).await?;
        let inserted = sqlx::query(
        "INSERT INTO cron_migration_imports(schedule_id,tenant_id,migration_id,ownership_epoch,last_fire_at,snapshot_sha256) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT DO NOTHING",
    )
    .bind(schedule.id.to_string()).bind(schedule.tenant_id.as_str()).bind(snapshot.migration_id.to_string())
    .bind(epoch).bind(snapshot.last_fire_at.map(ts)).bind(digest)
    .execute(&mut *tx).await?.rows_affected() == 1;
        if inserted {
            create_on(&mut tx, schedule).await?;
        } else {
            let same: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM cron_migration_imports ci JOIN cron_schedules cs ON cs.id=ci.schedule_id WHERE ci.schedule_id=?1 AND ci.tenant_id=?2 AND ci.migration_id=?3 AND ci.ownership_epoch=?4 AND ci.snapshot_sha256=?5)",
        ).bind(schedule.id.to_string()).bind(schedule.tenant_id.as_str()).bind(snapshot.migration_id.to_string())
          .bind(epoch).bind(digest).fetch_one(&mut *tx).await?;
            if !same {
                return Err(StorageError::Conflict(
                    "cron schedule already belongs to another migration".into(),
                ));
            }
        }
        tx.commit().await?;
        Ok(())
    }

    async fn get_cron_schedule(&self, id: Uuid) -> Result<Option<CronSchedule>, StorageError> {
        cron::get(self, id).await
    }

    async fn list_all_cron_schedules(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        let storage = self;

        let rows = if let Some(tid) = tenant_id {
            sqlx::query("SELECT * FROM cron_schedules WHERE tenant_id=?1 ORDER BY created_at")
                .bind(tid.as_str())
                .fetch_all(&storage.pool)
                .await
        } else {
            sqlx::query("SELECT * FROM cron_schedules ORDER BY created_at")
                .fetch_all(&storage.pool)
                .await
        }?;
        rows.iter().map(row_to_cron).collect()
    }

    async fn list_cron_schedules(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        let storage = self;

        let cap = limit.min(1000) as i64;
        let rows = if let Some(tid) = tenant_id {
            sqlx::query(
                "SELECT * FROM cron_schedules WHERE tenant_id=?1 ORDER BY created_at LIMIT ?2",
            )
            .bind(tid.as_str())
            .bind(cap)
            .fetch_all(&storage.pool)
            .await
        } else {
            sqlx::query("SELECT * FROM cron_schedules ORDER BY created_at LIMIT ?1")
                .bind(cap)
                .fetch_all(&storage.pool)
                .await
        }?;
        rows.iter().map(row_to_cron).collect()
    }

    async fn list_cron_schedules_page(
        &self,
        tenant_id: Option<&TenantId>,
        before: Option<Uuid>,
        filter: &orch8_types::cron::CronInventoryFilter,
        limit: u32,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        let storage = self;

        let mut query =
            sqlx::QueryBuilder::<sqlx::Sqlite>::new("SELECT * FROM cron_schedules WHERE TRUE");
        if let Some(tenant_id) = tenant_id {
            query
                .push(" AND tenant_id = ")
                .push_bind(tenant_id.as_str());
        }
        if let Some(before) = before {
            query.push(" AND id < ").push_bind(before.to_string());
        }
        if let Some(namespace) = &filter.namespace {
            query.push(" AND namespace = ").push_bind(namespace);
        }
        if let Some(sequence_id) = filter.sequence_id {
            query
                .push(" AND sequence_id = ")
                .push_bind(sequence_id.to_string());
        }
        if let Some(enabled) = filter.enabled {
            query.push(" AND enabled = ").push_bind(enabled);
        }
        query
            .push(" ORDER BY id DESC LIMIT ")
            .push_bind(i64::from(limit.min(201)));
        let rows = query.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_cron).collect()
    }

    async fn update_cron_schedule(&self, schedule: &CronSchedule) -> Result<(), StorageError> {
        let storage = self;
        let s = schedule;

        sqlx::query("UPDATE cron_schedules SET cron_expr=?2, timezone=?3, enabled=?4, metadata=?5, next_fire_at=?6, overlap_policy=?7, claimed_until=NULL, updated_at=?8 WHERE id=?1")
        .bind(s.id.to_string())
        .bind(&s.cron_expr)
        .bind(&s.timezone)
        .bind(s.enabled as i32)
        .bind(serde_json::to_string(&s.metadata)?)
        .bind(s.next_fire_at.map(ts))
        .bind(s.overlap_policy.to_string())
        .bind(ts(Utc::now()))
        .execute(&storage.pool).await?;
        Ok(())
    }

    async fn delete_cron_schedule(&self, id: Uuid) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("DELETE FROM cron_schedules WHERE id=?1")
            .bind(id.to_string())
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn review_cron_schedule(&self, id: Uuid) -> Result<Option<CronSchedule>, StorageError> {
        cron::get(self, id).await
    }

    async fn update_reviewed_cron_schedule(
        &self,
        schedule: &CronSchedule,
        revision: &str,
    ) -> Result<Option<CronSchedule>, StorageError> {
        use super::cron::matches_revision;

        let storage = self;
        let s = schedule;

        let mut tx = begin_immediate(&storage.pool).await?;
        if !matches_revision(&mut tx, s.id, &s.tenant_id, revision).await? {
            return Ok(None);
        }
        let row = sqlx::query(
            "UPDATE cron_schedules
         SET cron_expr=?2, timezone=?3, enabled=?4, metadata=?5, next_fire_at=?6,
             overlap_policy=?7, claimed_until=NULL, updated_at=?8
         WHERE id=?1 RETURNING *",
        )
        .bind(s.id.to_string())
        .bind(&s.cron_expr)
        .bind(&s.timezone)
        .bind(s.enabled as i32)
        .bind(serde_json::to_string(&s.metadata)?)
        .bind(s.next_fire_at.map(ts))
        .bind(s.overlap_policy.to_string())
        .bind(ts(Utc::now()))
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        row.as_ref().map(row_to_cron).transpose()
    }

    async fn delete_reviewed_cron_schedule(
        &self,
        id: Uuid,
        tenant_id: &TenantId,
        revision: &str,
    ) -> Result<bool, StorageError> {
        use super::cron::matches_revision;

        let storage = self;

        let mut tx = begin_immediate(&storage.pool).await?;
        if !matches_revision(&mut tx, id, tenant_id, revision).await? {
            return Ok(false);
        }
        let removed = sqlx::query("DELETE FROM cron_schedules WHERE id = ?1")
            .bind(id.to_string())
            .execute(&mut *tx)
            .await?
            .rows_affected()
            == 1;
        tx.commit().await?;
        Ok(removed)
    }

    async fn claim_due_cron_schedules(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        use super::cron::claim_due_inner;

        let storage = self;

        let now_str = ts(now);
        let lease_until_str = ts(now + chrono::Duration::seconds(crate::CRON_CLAIM_LEASE_SECS));

        // Retain transaction ownership through row decoding: errors and cancelled
        // futures roll back the claim before the connection is reused.
        let mut conn = begin_immediate(&storage.pool).await?;
        let schedules = claim_due_inner(&mut conn, &now_str, &lease_until_str).await?;
        conn.commit().await?;
        Ok(schedules)
    }

    async fn advance_claimed_cron_schedule(
        &self,
        claimed: &CronSchedule,
        finished_at: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
        skipped: bool,
    ) -> Result<bool, StorageError> {
        let storage = self;

        let result = sqlx::query(
            "UPDATE cron_schedules
         SET last_triggered_at=?5, next_fire_at=?6, claimed_until=NULL, updated_at=?5,
             skipped_fires=skipped_fires + CASE WHEN ?7 THEN 1 ELSE 0 END,
             last_skipped_at=CASE WHEN ?7 THEN ?5 ELSE last_skipped_at END
         WHERE id=?1 AND tenant_id=?2 AND next_fire_at=?3 AND updated_at=?4
           AND enabled=1 AND claimed_until IS NOT NULL",
        )
        .bind(claimed.id.to_string())
        .bind(claimed.tenant_id.as_str())
        .bind(claimed.next_fire_at.map(ts))
        .bind(ts(claimed.updated_at))
        .bind(ts(finished_at))
        .bind(ts(next_fire_at))
        .bind(skipped)
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn update_cron_fire_times(
        &self,
        id: Uuid,
        last_triggered_at: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("UPDATE cron_schedules SET last_triggered_at=?2, next_fire_at=?3, claimed_until=NULL, updated_at=?4 WHERE id=?1")
        .bind(id.to_string())
        .bind(ts(last_triggered_at))
        .bind(ts(next_fire_at))
        .bind(ts(Utc::now()))
        .execute(&storage.pool).await?;
        Ok(())
    }

    async fn record_cron_skip(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
        "UPDATE cron_schedules SET skipped_fires = skipped_fires + 1, last_skipped_at = ?2, last_triggered_at = ?2, next_fire_at = ?3, claimed_until = NULL, updated_at = ?2 WHERE id = ?1",
    )
    .bind(id.to_string())
    .bind(ts(now))
    .bind(ts(next_fire_at))
    .execute(&storage.pool)
    .await?;
        Ok(())
    }

    async fn active_instance_ids_for_cron(
        &self,
        cron_id: Uuid,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError> {
        let storage = self;

        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT id FROM task_instances \
         WHERE json_extract(metadata, '$.cron_schedule_id') = ?1 \
           AND state IN ('scheduled', 'running', 'waiting', 'paused') \
         ORDER BY created_at LIMIT ?2",
        )
        .bind(cron_id.to_string())
        .bind(i64::from(limit))
        .fetch_all(&storage.pool)
        .await?;
        rows.into_iter()
            .map(|(id,)| {
                let uuid = Uuid::parse_str(&id)
                    .map_err(|e| StorageError::Query(format!("invalid instance uuid {id}: {e}")))?;
                Ok(InstanceId::from_uuid(uuid))
            })
            .collect()
    }

    // === Rate Limits ===

    async fn check_rate_limit(
        &self,
        tenant_id: &TenantId,
        resource_key: &ResourceKey,
        now: DateTime<Utc>,
    ) -> Result<RateLimitCheck, StorageError> {
        use super::rate_limits::check_rate_limit_inner;

        let storage = self;

        // Keep the write reservation while deciding and incrementing. SQLx owns
        // transaction cleanup, including when this future is cancelled.
        let mut tx = begin_immediate(&storage.pool).await?;
        let check = check_rate_limit_inner(&mut tx, tenant_id, resource_key, now).await?;
        tx.commit().await?;
        Ok(check)
    }

    async fn upsert_rate_limit(&self, limit: &RateLimit) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
        "INSERT INTO rate_limits (id,tenant_id,resource_key,max_count,window_seconds,current_count,window_start) VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(tenant_id,resource_key) DO UPDATE SET max_count=?4, window_seconds=?5"
    )
    .bind(limit.id.to_string())
    .bind(limit.tenant_id.as_str())
    .bind(limit.resource_key.as_str())
    .bind(i64::from(limit.max_count))
    .bind(i64::from(limit.window_seconds))
    .bind(i64::from(limit.current_count))
    .bind(ts(limit.window_start))
    .execute(&storage.pool).await?;
        Ok(())
    }

    async fn get_placement_policies(
        &self,
        tenant_id: &TenantId,
    ) -> Result<orch8_types::placement::PlacementPolicies, StorageError> {
        let storage = self;

        let row: Option<(String,)> =
            sqlx::query_as("SELECT policies FROM placement_policies WHERE tenant_id = ?1")
                .bind(tenant_id.as_str())
                .fetch_optional(&storage.pool)
                .await?;
        match row {
            None => Ok(PlacementPolicies::default()),
            Some((text,)) => serde_json::from_str(&text).map_err(StorageError::Serialization),
        }
    }

    async fn put_placement_policies(
        &self,
        tenant_id: &TenantId,
        policies: &orch8_types::placement::PlacementPolicies,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
        "INSERT INTO placement_policies (tenant_id, policies, updated_at) VALUES (?1, ?2, ?3) \
         ON CONFLICT (tenant_id) DO UPDATE SET policies = excluded.policies, updated_at = excluded.updated_at",
    )
    .bind(tenant_id.as_str())
    .bind(serde_json::to_string(policies)?)
    .bind(ts(Utc::now()))
    .execute(&storage.pool)
    .await?;
        Ok(())
    }

    async fn upsert_rate_budget(
        &self,
        budget: &orch8_types::placement::RateBudget,
    ) -> Result<orch8_types::placement::RateBudget, StorageError> {
        use super::placement::BUDGET_COLUMNS;
        use super::placement::row_to_budget;

        let storage = self;

        let mut tx = begin_immediate(&storage.pool).await?;
        sqlx::query(
        "INSERT INTO rate_budgets (tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?3, ?5) \
         ON CONFLICT (tenant_id, budget_key) DO UPDATE SET \
           capacity = excluded.capacity, refill_per_sec = excluded.refill_per_sec, \
           tokens = MIN(rate_budgets.tokens, excluded.capacity)",
    )
    .bind(&budget.tenant_id)
    .bind(&budget.key)
    .bind(i64::from(budget.capacity))
    .bind(budget.refill_per_sec)
    .bind(ts(budget.updated_at))
    .execute(&mut *tx)
    .await?;
        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {BUDGET_COLUMNS} FROM rate_budgets WHERE tenant_id = ?1 AND budget_key = ?2"
        )))
        .bind(&budget.tenant_id)
        .bind(&budget.key)
        .fetch_one(&mut *tx)
        .await?;
        let stored = row_to_budget(&row)?;
        tx.commit().await?;
        Ok(stored)
    }

    async fn list_rate_budgets(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::placement::RateBudget>, StorageError> {
        use super::placement::BUDGET_COLUMNS;
        use super::placement::row_to_budget;

        let storage = self;

        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT {BUDGET_COLUMNS} FROM rate_budgets WHERE tenant_id = ?1 ORDER BY budget_key"
        )))
        .bind(tenant_id.as_str())
        .fetch_all(&storage.pool)
        .await?;
        rows.iter().map(row_to_budget).collect()
    }

    async fn get_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
    ) -> Result<Option<orch8_types::placement::RateBudget>, StorageError> {
        use super::placement::BUDGET_COLUMNS;
        use super::placement::row_to_budget;

        let storage = self;

        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {BUDGET_COLUMNS} FROM rate_budgets WHERE tenant_id = ?1 AND budget_key = ?2"
        )))
        .bind(tenant_id.as_str())
        .bind(key)
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref().map(row_to_budget).transpose()
    }

    async fn change_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
        change: orch8_types::placement::RateBudgetChange,
        now: DateTime<Utc>,
    ) -> Result<Option<orch8_types::placement::RateBudget>, StorageError> {
        use super::placement::BUDGET_COLUMNS;
        use super::placement::row_to_budget;

        let storage = self;

        let statement = match change {
        RateBudgetChange::Create { settings } => sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO rate_budgets (tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?3, ?5)
             ON CONFLICT (tenant_id, budget_key) DO NOTHING RETURNING {BUDGET_COLUMNS}"
        )))
        .bind(tenant_id.as_str())
        .bind(key)
        .bind(i64::from(settings.capacity))
        .bind(settings.refill_per_sec)
        .bind(ts(now)),
        RateBudgetChange::Update { expected, settings } => sqlx::query(AssertSqlSafe(format!(
            "UPDATE rate_budgets SET capacity = ?5, refill_per_sec = ?6, tokens = MIN(tokens, ?5)
             WHERE tenant_id = ?1 AND budget_key = ?2 AND capacity = ?3 AND refill_per_sec = ?4
             RETURNING {BUDGET_COLUMNS}"
        )))
        .bind(tenant_id.as_str())
        .bind(key)
        .bind(i64::from(expected.capacity))
        .bind(expected.refill_per_sec)
        .bind(i64::from(settings.capacity))
        .bind(settings.refill_per_sec),
        RateBudgetChange::Delete { expected } => sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM rate_budgets
             WHERE tenant_id = ?1 AND budget_key = ?2 AND capacity = ?3 AND refill_per_sec = ?4
             RETURNING {BUDGET_COLUMNS}"
        )))
        .bind(tenant_id.as_str())
        .bind(key)
        .bind(i64::from(expected.capacity))
        .bind(expected.refill_per_sec),
    };
        let row = statement.fetch_optional(&storage.pool).await?;
        row.as_ref().map(row_to_budget).transpose()
    }

    async fn delete_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
    ) -> Result<bool, StorageError> {
        let storage = self;

        let result =
            sqlx::query("DELETE FROM rate_budgets WHERE tenant_id = ?1 AND budget_key = ?2")
                .bind(tenant_id.as_str())
                .bind(key)
                .execute(&storage.pool)
                .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn take_rate_budget_token(
        &self,
        tenant_id: &TenantId,
        key: &str,
        now: DateTime<Utc>,
    ) -> Result<orch8_types::placement::RateBudgetCheck, StorageError> {
        use super::placement::BUDGET_COLUMNS;
        use super::placement::row_to_budget;

        let storage = self;

        // BEGIN IMMEDIATE holds the write reservation across read-decide-write.
        let mut tx = begin_immediate(&storage.pool).await?;
        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {BUDGET_COLUMNS} FROM rate_budgets WHERE tenant_id = ?1 AND budget_key = ?2"
        )))
        .bind(tenant_id.as_str())
        .bind(key)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(RateBudgetCheck::Unconfigured);
        };
        let budget = row_to_budget(&row)?;
        let now = now.max(budget.updated_at);
        let (tokens, check) = take_token(
            budget.capacity,
            budget.refill_per_sec,
            budget.tokens,
            budget.updated_at,
            now,
        );
        sqlx::query(
        "UPDATE rate_budgets SET tokens = ?3, updated_at = ?4 WHERE tenant_id = ?1 AND budget_key = ?2",
    )
    .bind(tenant_id.as_str())
    .bind(key)
    .bind(tokens)
    .bind(ts(now))
    .execute(&mut *tx)
    .await?;
        tx.commit().await?;
        Ok(check)
    }
}
