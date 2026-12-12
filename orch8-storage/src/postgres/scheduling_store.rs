//! Native postgres implementation of `SchedulingStore`.

use super::PostgresStorage;
use super::rows::CronRow;

use super::InstanceId;
use super::async_trait;
use super::cron;

use chrono::DateTime;
use chrono::Utc;

use orch8_types::cron::CronSchedule;
use orch8_types::error::StorageError;
use orch8_types::ids::ResourceKey;
use orch8_types::ids::TenantId;
use orch8_types::placement::{PlacementPolicies, RateBudget};

use orch8_types::rate_limit::RateLimit;
use orch8_types::rate_limit::RateLimitCheck;
use uuid::Uuid;

#[async_trait]
impl crate::SchedulingStore for PostgresStorage {
    async fn create_cron_schedule(&self, schedule: &CronSchedule) -> Result<(), StorageError> {
        use super::cron::create_on;

        let store = self;

        let mut conn = store.pool.acquire().await?;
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

        let store = self;

        let mut tx = store.pool.begin().await?;
        let inserted = sqlx::query(
        "INSERT INTO cron_migration_imports(schedule_id,tenant_id,migration_id,ownership_epoch,last_fire_at,snapshot_sha256) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING",
    )
    .bind(schedule.id).bind(schedule.tenant_id.as_str()).bind(snapshot.migration_id)
    .bind(epoch).bind(snapshot.last_fire_at).bind(digest)
    .execute(&mut *tx).await?.rows_affected() == 1;
        if inserted {
            create_on(&mut tx, schedule).await?;
        } else {
            let same: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM cron_migration_imports ci JOIN cron_schedules cs ON cs.id=ci.schedule_id WHERE ci.schedule_id=$1 AND ci.tenant_id=$2 AND ci.migration_id=$3 AND ci.ownership_epoch=$4 AND ci.snapshot_sha256=$5)",
        ).bind(schedule.id).bind(schedule.tenant_id.as_str()).bind(snapshot.migration_id)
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
        let store = self;

        let rows = if let Some(tid) = tenant_id {
            sqlx::query_as::<_, CronRow>(
                r"SELECT id, tenant_id, namespace, sequence_id, cron_expr, timezone, enabled,
                     metadata, overlap_policy, skipped_fires, last_skipped_at,
                 last_triggered_at, next_fire_at, created_at, updated_at
              FROM cron_schedules WHERE tenant_id = $1 ORDER BY created_at",
            )
            .bind(tid.as_str())
            .fetch_all(&store.pool)
            .await?
        } else {
            sqlx::query_as::<_, CronRow>(
                r"SELECT id, tenant_id, namespace, sequence_id, cron_expr, timezone, enabled,
                     metadata, overlap_policy, skipped_fires, last_skipped_at,
                 last_triggered_at, next_fire_at, created_at, updated_at
              FROM cron_schedules ORDER BY created_at",
            )
            .fetch_all(&store.pool)
            .await?
        };
        Ok(rows.into_iter().map(CronRow::into_schedule).collect())
    }

    async fn list_cron_schedules(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        let store = self;

        let cap = i64::from(limit.min(1000));
        let rows = if let Some(tid) = tenant_id {
            sqlx::query_as::<_, CronRow>(
                r"SELECT id, tenant_id, namespace, sequence_id, cron_expr, timezone, enabled,
                     metadata, overlap_policy, skipped_fires, last_skipped_at,
                 last_triggered_at, next_fire_at, created_at, updated_at
              FROM cron_schedules WHERE tenant_id = $1 ORDER BY created_at LIMIT $2",
            )
            .bind(tid.as_str())
            .bind(cap)
            .fetch_all(&store.pool)
            .await?
        } else {
            sqlx::query_as::<_, CronRow>(
                r"SELECT id, tenant_id, namespace, sequence_id, cron_expr, timezone, enabled,
                     metadata, overlap_policy, skipped_fires, last_skipped_at,
                 last_triggered_at, next_fire_at, created_at, updated_at
              FROM cron_schedules ORDER BY created_at LIMIT $1",
            )
            .bind(cap)
            .fetch_all(&store.pool)
            .await?
        };
        Ok(rows.into_iter().map(CronRow::into_schedule).collect())
    }

    async fn list_cron_schedules_page(
        &self,
        tenant_id: Option<&TenantId>,
        before: Option<Uuid>,
        filter: &orch8_types::cron::CronInventoryFilter,
        limit: u32,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        let store = self;

        let mut query =
            sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT * FROM cron_schedules WHERE TRUE");
        if let Some(tenant_id) = tenant_id {
            query
                .push(" AND tenant_id = ")
                .push_bind(tenant_id.as_str());
        }
        if let Some(before) = before {
            query.push(" AND id < ").push_bind(before);
        }
        if let Some(namespace) = &filter.namespace {
            query.push(" AND namespace = ").push_bind(namespace);
        }
        if let Some(sequence_id) = filter.sequence_id {
            query.push(" AND sequence_id = ").push_bind(sequence_id);
        }
        if let Some(enabled) = filter.enabled {
            query.push(" AND enabled = ").push_bind(enabled);
        }
        query
            .push(" ORDER BY id DESC LIMIT ")
            .push_bind(i64::from(limit.min(201)));
        let rows = query
            .build_query_as::<CronRow>()
            .fetch_all(&store.pool)
            .await?;
        Ok(rows.into_iter().map(CronRow::into_schedule).collect())
    }

    async fn update_cron_schedule(&self, schedule: &CronSchedule) -> Result<(), StorageError> {
        let store = self;
        let s = schedule;

        sqlx::query(
            r"UPDATE cron_schedules
          SET cron_expr=$2, timezone=$3, enabled=$4, metadata=$5, next_fire_at=$6,
              overlap_policy=$7, claimed_until=NULL, updated_at=NOW()
          WHERE id=$1",
        )
        .bind(s.id)
        .bind(&s.cron_expr)
        .bind(&s.timezone)
        .bind(s.enabled)
        .bind(&s.metadata)
        .bind(s.next_fire_at)
        .bind(s.overlap_policy.to_string())
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn delete_cron_schedule(&self, id: Uuid) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("DELETE FROM cron_schedules WHERE id = $1")
            .bind(id)
            .execute(&store.pool)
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

        let store = self;
        let s = schedule;

        let mut tx = store.pool.begin().await?;
        if !matches_revision(&mut tx, s.id, &s.tenant_id, revision).await? {
            return Ok(None);
        }
        let row = sqlx::query_as::<_, CronRow>(
            "UPDATE cron_schedules
         SET cron_expr=$2, timezone=$3, enabled=$4, metadata=$5, next_fire_at=$6,
             overlap_policy=$7, claimed_until=NULL, updated_at=NOW()
         WHERE id=$1 RETURNING *",
        )
        .bind(s.id)
        .bind(&s.cron_expr)
        .bind(&s.timezone)
        .bind(s.enabled)
        .bind(&s.metadata)
        .bind(s.next_fire_at)
        .bind(s.overlap_policy.to_string())
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(row.map(CronRow::into_schedule))
    }

    async fn delete_reviewed_cron_schedule(
        &self,
        id: Uuid,
        tenant_id: &TenantId,
        revision: &str,
    ) -> Result<bool, StorageError> {
        use super::cron::matches_revision;

        let store = self;

        let mut tx = store.pool.begin().await?;
        if !matches_revision(&mut tx, id, tenant_id, revision).await? {
            return Ok(false);
        }
        let removed = sqlx::query("DELETE FROM cron_schedules WHERE id = $1")
            .bind(id)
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
        let store = self;

        // `LIMIT 100` caps one tick's claim: after a long outage an unbounded
        // claim would burst-spawn every due schedule at once. Stragglers are
        // picked up on subsequent ticks.
        //
        // The claim is a lease (`claimed_until`), not a permanent mark: advancing
        // the fire times (`update_fire_times` / `record_skip`) clears it, and if
        // the claimer fails or crashes before that, the lease expires and the
        // schedule is re-claimed. The old `last_triggered_at = now` mark gated on
        // `last_triggered_at < next_fire_at` disabled the schedule forever on
        // any failure in between. Re-fires are deduped by the instance
        // idempotency key `cron:<id>:<next_fire_at>`.
        //
        // L2-09: whether a schedule is *due* is judged against the caller's
        // `now` (it is a wall-clock fire time), but the claim lease itself runs
        // on the database clock so skewed nodes cannot steal or outlive a lease.
        #[allow(clippy::cast_precision_loss)]
        let lease_secs = super::super::CRON_CLAIM_LEASE_SECS as f64;
        let rows = sqlx::query_as::<_, CronRow>(
            r"UPDATE cron_schedules
          SET claimed_until = NOW() + make_interval(secs => $2), updated_at = NOW()
          WHERE id IN (
              SELECT id FROM cron_schedules
              WHERE enabled = TRUE
                AND next_fire_at <= $1
                AND (claimed_until IS NULL OR claimed_until < NOW())
              ORDER BY next_fire_at
              LIMIT 100
              FOR UPDATE SKIP LOCKED
          )
          RETURNING id, tenant_id, namespace, sequence_id, cron_expr, timezone, enabled,
                    metadata, overlap_policy, skipped_fires, last_skipped_at,
                 last_triggered_at, next_fire_at, created_at, updated_at",
        )
        .bind(now)
        .bind(lease_secs)
        .fetch_all(&store.pool)
        .await?;
        Ok(rows.into_iter().map(CronRow::into_schedule).collect())
    }

    async fn advance_claimed_cron_schedule(
        &self,
        claimed: &CronSchedule,
        finished_at: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
        skipped: bool,
    ) -> Result<bool, StorageError> {
        let store = self;

        let result = sqlx::query(
            "UPDATE cron_schedules
         SET last_triggered_at=$5, next_fire_at=$6, claimed_until=NULL, updated_at=NOW(),
             skipped_fires=skipped_fires + CASE WHEN $7 THEN 1 ELSE 0 END,
             last_skipped_at=CASE WHEN $7 THEN $5 ELSE last_skipped_at END
         WHERE id=$1 AND tenant_id=$2 AND next_fire_at=$3 AND updated_at=$4
           AND enabled=TRUE AND claimed_until IS NOT NULL",
        )
        .bind(claimed.id)
        .bind(claimed.tenant_id.as_str())
        .bind(claimed.next_fire_at)
        .bind(claimed.updated_at)
        .bind(finished_at)
        .bind(next_fire_at)
        .bind(skipped)
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn update_cron_fire_times(
        &self,
        id: Uuid,
        last_triggered_at: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
        "UPDATE cron_schedules SET last_triggered_at=$2, next_fire_at=$3, claimed_until=NULL, updated_at=NOW() WHERE id=$1",
    )
    .bind(id)
    .bind(last_triggered_at)
    .bind(next_fire_at)
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn record_cron_skip(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
            r"UPDATE cron_schedules
          SET skipped_fires = skipped_fires + 1,
              last_skipped_at = $2,
              last_triggered_at = $2,
              next_fire_at = $3,
              claimed_until = NULL,
              updated_at = NOW()
          WHERE id = $1",
        )
        .bind(id)
        .bind(now)
        .bind(next_fire_at)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn active_instance_ids_for_cron(
        &self,
        cron_id: Uuid,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError> {
        let store = self;

        let rows: Vec<(Uuid,)> = sqlx::query_as(
            r"SELECT id FROM task_instances
          WHERE metadata @> jsonb_build_object('cron_schedule_id', $1::text)
            AND state IN ('scheduled', 'running', 'waiting', 'paused')
          ORDER BY created_at
          LIMIT $2",
        )
        .bind(cron_id.to_string())
        .bind(i64::from(limit))
        .fetch_all(&store.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(id,)| orch8_types::ids::InstanceId::from_uuid(id))
            .collect())
    }

    async fn check_rate_limit(
        &self,
        tenant_id: &TenantId,
        resource_key: &ResourceKey,
        now: DateTime<Utc>,
    ) -> Result<RateLimitCheck, StorageError> {
        use orch8_types::rate_limit::RateLimitCheck;
        let store = self;

        // Single round-trip, genuinely atomic check-and-increment.
        //
        // `current_state` locks the row (`FOR UPDATE`) and evaluates
        // `window_expired`/`current_count`/`max_count` against the *pre-update*
        // values; the `UPDATE ... FROM` then writes the new counters computed
        // from that same locked snapshot, and `RETURNING` reports exactly the
        // values the decision was based on. Earlier this was two statements (an
        // UPDATE, then -- only on a zero-row match -- a separate SELECT to
        // compute `retry_after`), which raced: a concurrent writer could reset
        // the window between the two statements, so `retry_after` could reflect
        // a window this call never actually saw. Locking + deciding + writing in
        // one statement removes that window entirely.
        let row = sqlx::query_as::<_, CheckResult>(
            r"
        WITH current_state AS (
            SELECT
                tenant_id, resource_key, current_count, max_count,
                window_start, window_seconds,
                (window_start + make_interval(secs => window_seconds::double precision) <= $3)
                    AS window_expired
            FROM rate_limits
            WHERE tenant_id = $1 AND resource_key = $2
            FOR UPDATE
        )
        UPDATE rate_limits r
        SET
            current_count = CASE
                WHEN cs.window_expired THEN 1
                WHEN cs.current_count < cs.max_count THEN cs.current_count + 1
                ELSE cs.current_count
            END,
            window_start = CASE
                WHEN cs.window_expired THEN $3
                ELSE cs.window_start
            END
        FROM current_state cs
        WHERE r.tenant_id = cs.tenant_id AND r.resource_key = cs.resource_key
        RETURNING
            cs.window_expired, cs.current_count, cs.max_count,
            cs.window_start, cs.window_seconds
        ",
        )
        .bind(tenant_id.as_str())
        .bind(resource_key.as_str())
        .bind(now)
        .fetch_optional(&store.pool)
        .await?;

        match row {
            // No row: no rate limit configured for this (tenant, resource) pair.
            None => Ok(RateLimitCheck::Allowed),
            Some(r) if (r.window_expired && r.max_count > 0) || r.current_count < r.max_count => {
                Ok(RateLimitCheck::Allowed)
            }
            Some(r) => {
                let window_end =
                    r.window_start + chrono::Duration::seconds(i64::from(r.window_seconds));
                Ok(RateLimitCheck::Exceeded {
                    retry_after: window_end,
                })
            }
        }
    }

    async fn upsert_rate_limit(&self, limit: &RateLimit) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
        r"
        INSERT INTO rate_limits (id, tenant_id, resource_key, max_count, window_seconds, current_count, window_start)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (tenant_id, resource_key) DO UPDATE
        SET max_count = $4, window_seconds = $5
        ",
    )
    .bind(limit.id)
    .bind(limit.tenant_id.as_str())
    .bind(limit.resource_key.as_str())
    .bind(limit.max_count)
    .bind(limit.window_seconds)
    .bind(limit.current_count)
    .bind(limit.window_start)
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn get_placement_policies(
        &self,
        tenant_id: &TenantId,
    ) -> Result<orch8_types::placement::PlacementPolicies, StorageError> {
        let store = self;

        let row: Option<(serde_json::Value,)> =
            sqlx::query_as("SELECT policies FROM placement_policies WHERE tenant_id = $1")
                .bind(tenant_id.as_str())
                .fetch_optional(&store.pool)
                .await?;
        match row {
            None => Ok(PlacementPolicies::default()),
            Some((value,)) => serde_json::from_value(value).map_err(StorageError::Serialization),
        }
    }

    async fn put_placement_policies(
        &self,
        tenant_id: &TenantId,
        policies: &orch8_types::placement::PlacementPolicies,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
            r"INSERT INTO placement_policies (tenant_id, policies, updated_at)
          VALUES ($1, $2, NOW())
          ON CONFLICT (tenant_id) DO UPDATE SET policies = EXCLUDED.policies, updated_at = NOW()",
        )
        .bind(tenant_id.as_str())
        .bind(serde_json::to_value(policies)?)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn upsert_rate_budget(
        &self,
        budget: &orch8_types::placement::RateBudget,
    ) -> Result<orch8_types::placement::RateBudget, StorageError> {
        let store = self;

        let row = sqlx::query_as::<_, BudgetRow>(
        r"INSERT INTO rate_budgets (tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at)
          VALUES ($1, $2, $3, $4, $3, $5)
          ON CONFLICT (tenant_id, budget_key) DO UPDATE
          SET capacity = EXCLUDED.capacity,
              refill_per_sec = EXCLUDED.refill_per_sec,
              tokens = LEAST(rate_budgets.tokens, EXCLUDED.capacity::double precision)
          RETURNING tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at",
    )
    .bind(&budget.tenant_id)
    .bind(&budget.key)
    .bind(i32::try_from(budget.capacity).unwrap_or(i32::MAX))
    .bind(budget.refill_per_sec)
    .bind(budget.updated_at)
    .fetch_one(&store.pool)
    .await?;
        Ok(row.into())
    }

    async fn list_rate_budgets(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::placement::RateBudget>, StorageError> {
        let store = self;

        let rows = sqlx::query_as::<_, BudgetRow>(
            "SELECT tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at \
         FROM rate_budgets WHERE tenant_id = $1 ORDER BY budget_key",
        )
        .bind(tenant_id.as_str())
        .fetch_all(&store.pool)
        .await?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    async fn get_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
    ) -> Result<Option<orch8_types::placement::RateBudget>, StorageError> {
        let storage = self;

        let row = sqlx::query_as::<_, BudgetRow>(
            "SELECT tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at \
         FROM rate_budgets WHERE tenant_id = $1 AND budget_key = $2",
        )
        .bind(tenant_id.as_str())
        .bind(key)
        .fetch_optional(&storage.pool)
        .await?;
        Ok(row.map(Into::into))
    }

    async fn change_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
        change: orch8_types::placement::RateBudgetChange,
        now: DateTime<Utc>,
    ) -> Result<Option<orch8_types::placement::RateBudget>, StorageError> {
        use orch8_types::placement::RateBudgetChange;
        let storage = self;

        let capacity = |value| i32::try_from(value).unwrap_or(i32::MAX);
        let statement = match change {
        RateBudgetChange::Create { settings } => sqlx::query_as::<_, BudgetRow>(
            "INSERT INTO rate_budgets (tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at)
             VALUES ($1, $2, $3, $4, $3, $5) ON CONFLICT (tenant_id, budget_key) DO NOTHING
             RETURNING tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at",
        )
        .bind(tenant_id.as_str())
        .bind(key)
        .bind(capacity(settings.capacity))
        .bind(settings.refill_per_sec)
        .bind(now),
        RateBudgetChange::Update { expected, settings } => sqlx::query_as::<_, BudgetRow>(
            "UPDATE rate_budgets SET capacity = $5, refill_per_sec = $6,
                                    tokens = LEAST(tokens, $5::integer::double precision)
             WHERE tenant_id = $1 AND budget_key = $2 AND capacity = $3 AND refill_per_sec = $4
             RETURNING tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at",
        )
        .bind(tenant_id.as_str())
        .bind(key)
        .bind(capacity(expected.capacity))
        .bind(expected.refill_per_sec)
        .bind(capacity(settings.capacity))
        .bind(settings.refill_per_sec),
        RateBudgetChange::Delete { expected } => sqlx::query_as::<_, BudgetRow>(
            "DELETE FROM rate_budgets
             WHERE tenant_id = $1 AND budget_key = $2 AND capacity = $3 AND refill_per_sec = $4
             RETURNING tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at",
        )
        .bind(tenant_id.as_str())
        .bind(key)
        .bind(capacity(expected.capacity))
        .bind(expected.refill_per_sec),
    };
        let row = statement.fetch_optional(&storage.pool).await?;
        Ok(row.map(Into::into))
    }

    async fn delete_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
    ) -> Result<bool, StorageError> {
        let store = self;

        let result =
            sqlx::query("DELETE FROM rate_budgets WHERE tenant_id = $1 AND budget_key = $2")
                .bind(tenant_id.as_str())
                .bind(key)
                .execute(&store.pool)
                .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn take_rate_budget_token(
        &self,
        tenant_id: &TenantId,
        key: &str,
        now: DateTime<Utc>,
    ) -> Result<orch8_types::placement::RateBudgetCheck, StorageError> {
        use orch8_types::placement::RateBudgetCheck;
        use orch8_types::placement::take_token;
        let store = self;

        let mut tx = store.pool.begin().await?;
        let row = sqlx::query_as::<_, BudgetRow>(
            "SELECT tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at \
         FROM rate_budgets WHERE tenant_id = $1 AND budget_key = $2 FOR UPDATE",
        )
        .bind(tenant_id.as_str())
        .bind(key)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(RateBudgetCheck::Unconfigured);
        };
        // Never move `updated_at` backwards (clock skew between nodes).
        let now = now.max(row.updated_at);
        let capacity = u32::try_from(row.capacity).unwrap_or(1);
        let (tokens, check) = take_token(
            capacity,
            row.refill_per_sec,
            row.tokens,
            row.updated_at,
            now,
        );
        sqlx::query(
        "UPDATE rate_budgets SET tokens = $3, updated_at = $4 WHERE tenant_id = $1 AND budget_key = $2",
    )
    .bind(tenant_id.as_str())
    .bind(key)
    .bind(tokens)
    .bind(now)
    .execute(&mut *tx)
    .await?;
        tx.commit().await?;
        Ok(check)
    }
}

/// Row returned from the atomic lock-decide-write query.
#[derive(sqlx::FromRow)]
struct CheckResult {
    window_expired: bool,
    current_count: i32,
    max_count: i32,
    window_start: DateTime<Utc>,
    window_seconds: i32,
}

#[derive(sqlx::FromRow)]
struct BudgetRow {
    tenant_id: String,
    budget_key: String,
    capacity: i32,
    refill_per_sec: f64,
    tokens: f64,
    updated_at: DateTime<Utc>,
}

impl From<BudgetRow> for RateBudget {
    fn from(row: BudgetRow) -> Self {
        Self {
            tenant_id: row.tenant_id,
            key: row.budget_key,
            capacity: u32::try_from(row.capacity).unwrap_or(1),
            refill_per_sec: row.refill_per_sec,
            tokens: row.tokens,
            updated_at: row.updated_at,
        }
    }
}
