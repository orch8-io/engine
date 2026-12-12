//! Native sqlite implementation of `SequenceStore`.

use super::SqliteStorage;
use super::helpers::begin_immediate;
use super::helpers::parse_ts;
use super::helpers::row_to_sequence;
use super::helpers::ts;

use super::SequenceDefinition;
use super::async_trait;
use super::helpers;
use super::releases;

use chrono::Utc;
use orch8_types::error::StorageError;
use orch8_types::ids::Namespace;
use orch8_types::ids::SequenceId;
use orch8_types::ids::TenantId;

use orch8_types::release::ReleaseDecision;
use orch8_types::release::ReleaseState;

use sqlx::AssertSqlSafe;
use sqlx::Row;
use std::collections::HashSet;
use std::str::FromStr;
use uuid::Uuid;

#[async_trait]
impl crate::SequenceStore for SqliteStorage {
    // === Sequences ===

    async fn create_sequence(&self, seq: &SequenceDefinition) -> Result<(), StorageError> {
        use super::sequences::create_on;

        let storage = self;

        let mut tx = storage.pool.begin().await?;
        create_on(&mut tx, seq).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn get_sequence(
        &self,
        id: SequenceId,
    ) -> Result<Option<SequenceDefinition>, StorageError> {
        let storage = self;

        let row = sqlx::query("SELECT * FROM sequences WHERE id = ?1")
            .bind(id.to_string())
            .fetch_optional(&storage.pool)
            .await?;
        row.map(|r| row_to_sequence(&r)).transpose()
    }

    async fn get_sequences(
        &self,
        ids: &[SequenceId],
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        let storage = self;

        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut seen = HashSet::new();
        let unique_ids = ids
            .iter()
            .copied()
            .filter(|id| seen.insert(*id))
            .collect::<Vec<_>>();
        let mut result = Vec::new();
        let mut tx = storage.pool.begin().await?;
        for chunk in unique_ids.chunks(500) {
            let mut qb = sqlx::QueryBuilder::new("SELECT * FROM sequences WHERE id IN (");
            let mut separated = qb.separated(",");
            for id in chunk {
                separated.push_bind(id.to_string());
            }
            separated.push_unseparated(")");
            let rows = qb.build().fetch_all(&mut *tx).await?;
            result.extend(
                rows.iter()
                    .map(row_to_sequence)
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        tx.commit().await?;
        Ok(result)
    }

    async fn get_sequence_by_name(
        &self,
        tenant_id: &TenantId,
        namespace: &Namespace,
        name: &str,
        version: Option<i32>,
    ) -> Result<Option<SequenceDefinition>, StorageError> {
        let storage = self;

        let row = if let Some(v) = version {
            sqlx::query("SELECT * FROM sequences WHERE tenant_id=?1 AND namespace=?2 AND name=?3 AND version=?4")
            .bind(tenant_id.as_str()).bind(namespace.as_str()).bind(name).bind(v)
            .fetch_optional(&storage.pool).await
        } else {
            sqlx::query("SELECT * FROM sequences WHERE tenant_id=?1 AND namespace=?2 AND name=?3 AND deprecated=0 ORDER BY version DESC LIMIT 1")
            .bind(tenant_id.as_str()).bind(namespace.as_str()).bind(name)
            .fetch_optional(&storage.pool).await
        }?;
        row.map(|r| row_to_sequence(&r)).transpose()
    }

    async fn list_sequence_versions(
        &self,
        tenant_id: &TenantId,
        namespace: &Namespace,
        name: &str,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        let storage = self;

        let rows = sqlx::query("SELECT * FROM sequences WHERE tenant_id=?1 AND namespace=?2 AND name=?3 AND deprecated=0 ORDER BY version DESC")
        .bind(tenant_id.as_str()).bind(namespace.as_str()).bind(name)
        .fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_sequence).collect()
    }

    async fn list_sequences(
        &self,
        tenant_id: Option<&TenantId>,
        namespace: Option<&Namespace>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        let storage = self;

        let mut qb = sqlx::QueryBuilder::new("SELECT * FROM sequences WHERE 1=1");
        if let Some(t) = tenant_id {
            qb.push(" AND tenant_id = ");
            qb.push_bind(t.as_str().to_owned());
        }
        if let Some(n) = namespace {
            qb.push(" AND namespace = ");
            qb.push_bind(n.as_str().to_owned());
        }
        qb.push(" ORDER BY tenant_id, namespace, name, version DESC LIMIT ");
        qb.push_bind(limit as i64);
        qb.push(" OFFSET ");
        qb.push_bind(offset as i64);

        let rows = qb.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_sequence).collect()
    }

    async fn list_embed_visible_sequences(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        tenant_level: &crate::EmbedTenantLevel,
        limit: u32,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        let storage = self;

        let mut qb = sqlx::QueryBuilder::new("SELECT s.* FROM sequences s WHERE s.tenant_id = ");
        qb.push_bind(tenant_id.as_str().to_owned());
        qb.push(" AND s.deprecated = 0 AND (s.sub_tenant = ");
        qb.push_bind(sub_tenant.to_owned());
        qb.push(" OR (s.sub_tenant IS NULL AND ((s.namespace = ");
        qb.push_bind(orch8_types::sub_tenant::GALLERY_NAMESPACE);
        qb.push(" AND json_extract(s.embed, '$.gallery') = 1)");
        match tenant_level {
            crate::EmbedTenantLevel::None => {}
            crate::EmbedTenantLevel::All => {
                qb.push(" OR 1=1");
            }
            crate::EmbedTenantLevel::Names(pairs) => {
                for (ns, name) in pairs {
                    qb.push(" OR (s.namespace = ");
                    qb.push_bind(ns.clone());
                    qb.push(" AND s.name = ");
                    qb.push_bind(name.clone());
                    qb.push(")");
                }
            }
        }
        qb.push("))) AND s.version = (SELECT MAX(v.version) FROM sequences v WHERE v.tenant_id = s.tenant_id \
             AND v.namespace = s.namespace AND v.name = s.name AND v.deprecated = 0 \
             AND (v.sub_tenant IS s.sub_tenant)) \
             ORDER BY s.namespace, s.name LIMIT ");
        qb.push_bind(i64::from(limit));
        let rows = qb.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_sequence).collect()
    }

    async fn count_sub_tenant_sequence_names(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
    ) -> Result<u64, StorageError> {
        let storage = self;

        let n: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM (SELECT DISTINCT namespace, name FROM sequences \
         WHERE tenant_id = ?1 AND sub_tenant = ?2)",
        )
        .bind(tenant_id.as_str())
        .bind(sub_tenant)
        .fetch_one(&storage.pool)
        .await?;
        Ok(u64::try_from(n).unwrap_or(0))
    }

    async fn deprecate_sequence(&self, id: SequenceId) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("UPDATE sequences SET deprecated=1 WHERE id=?1")
            .bind(id.to_string())
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn update_sequence_status(
        &self,
        id: SequenceId,
        status: &str,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("UPDATE sequences SET status=?2 WHERE id=?1")
            .bind(id.to_string())
            .bind(status)
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn delete_sequence(&self, id: SequenceId) -> Result<(), StorageError> {
        use super::sequences::delete_on;

        let storage = self;

        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        let result = delete_on(&mut tx, id).await;
        super::finish_transaction(tx, result).await
    }

    async fn create_release(
        &self,
        release: &orch8_types::release::WorkflowRelease,
    ) -> Result<(), StorageError> {
        let storage = self;

        let policy = serde_json::to_value(release.in_flight_policy)
            .ok()
            .and_then(|v| v.as_str().map(ToString::to_string))
            .unwrap_or_else(|| "pin".to_string());
        sqlx::query(
            "INSERT INTO workflow_releases
            (id, tenant_id, namespace, sequence_name, baseline_sequence_id, baseline_version,
             candidate_sequence_id, candidate_version, state, canary_percent, gates,
             in_flight_policy, validation_summary, canary_started_at, created_at, updated_at,
             target)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)",
        )
        .bind(release.id.to_string())
        .bind(release.tenant_id.as_str())
        .bind(release.namespace.as_str())
        .bind(&release.sequence_name)
        .bind(release.baseline_sequence_id.as_uuid().to_string())
        .bind(release.baseline_version)
        .bind(release.candidate_sequence_id.as_uuid().to_string())
        .bind(release.candidate_version)
        .bind(release.state.as_str())
        .bind(i64::from(release.canary_percent))
        .bind(serde_json::to_string(&release.gates)?)
        .bind(policy)
        .bind(
            release
                .validation_summary
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
        )
        .bind(release.canary_started_at.map(ts))
        .bind(ts(release.created_at))
        .bind(ts(release.updated_at))
        .bind(
            release
                .target
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
        )
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn get_release(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError> {
        use super::releases::RELEASE_COLUMNS;
        use super::releases::row_to_release;

        let storage = self;

        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {RELEASE_COLUMNS} FROM workflow_releases WHERE id = ?1"
        )))
        .bind(id.to_string())
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref().map(row_to_release).transpose()
    }

    async fn list_releases(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::release::WorkflowRelease>, StorageError> {
        use super::releases::RELEASE_COLUMNS;
        use super::releases::row_to_release;

        let storage = self;

        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT {RELEASE_COLUMNS} FROM workflow_releases
         WHERE (?1 IS NULL OR tenant_id = ?1)
         ORDER BY created_at DESC LIMIT ?2"
        )))
        .bind(tenant_id.map(orch8_types::ids::TenantId::as_str))
        .bind(i64::from(limit))
        .fetch_all(&storage.pool)
        .await?;
        rows.iter().map(row_to_release).collect()
    }

    async fn list_release_page(
        &self,
        tenant: &TenantId,
        query: &crate::release_inventory::ReleasePageFilter,
        limit: u32,
    ) -> Result<Vec<orch8_types::release::WorkflowRelease>, StorageError> {
        use super::releases::RELEASE_COLUMNS;
        use super::releases::row_to_release;

        let storage = self;
        let filter = query;

        let mut qb = sqlx::QueryBuilder::new(format!(
            "SELECT {RELEASE_COLUMNS} FROM workflow_releases WHERE tenant_id = "
        ));
        qb.push_bind(tenant.as_str());
        if let Some((at, id)) = filter.before {
            qb.push(" AND (created_at, id) < (")
                .push_bind(ts(at))
                .push(", ")
                .push_bind(id.to_string())
                .push(")");
        }
        if let Some(state) = filter.state {
            qb.push(" AND state = ").push_bind(state.as_str());
        }
        for term in &filter.terms {
            qb.push(" AND instr(lower(sequence_name || char(10) || namespace || char(10) || id || char(10) || baseline_sequence_id || char(10) || candidate_sequence_id || char(10) || 'v' || baseline_version || char(10) || 'v' || candidate_version), ").push_bind(term.as_str()).push(") > 0");
        }
        qb.push(" ORDER BY created_at DESC, id DESC LIMIT ")
            .push_bind(i64::from(limit));
        let rows = qb.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_release).collect()
    }

    async fn list_release_terminal_runs(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        variant: orch8_types::release::ReleaseVariant,
        limit: u32,
    ) -> Result<Option<Vec<(Uuid, orch8_types::instance::InstanceState)>>, StorageError> {
        releases::terminal_runs(self, release, variant, limit)
            .await
            .map(Some)
    }

    async fn cas_release_state(
        &self,
        id: Uuid,
        expected: orch8_types::release::ReleaseState,
        next: orch8_types::release::ReleaseState,
        canary_percent: Option<u8>,
        canary_started_at: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<bool, StorageError> {
        let storage = self;

        let result = sqlx::query(
            "UPDATE workflow_releases
         SET state = ?3,
             canary_percent = COALESCE(?4, canary_percent),
             canary_started_at = COALESCE(?5, canary_started_at),
             updated_at = ?6
         WHERE id = ?1 AND state = ?2",
        )
        .bind(id.to_string())
        .bind(expected.as_str())
        .bind(next.as_str())
        .bind(canary_percent.map(i64::from))
        .bind(canary_started_at.map(ts))
        .bind(ts(Utc::now()))
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn cas_release_state_with_executors(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        next: orch8_types::release::ReleaseState,
        canary_percent: Option<u8>,
        executors: &[Uuid],
    ) -> Result<bool, StorageError> {
        use super::releases::matches_locked_release;

        let storage = self;

        let mut tx = begin_immediate(&storage.pool).await?;
        if !matches_locked_release(&mut tx, release).await? {
            tx.rollback().await?;
            return Ok(false);
        }

        let result = sqlx::query(
            "UPDATE workflow_releases
         SET state = ?3,
             canary_percent = COALESCE(?4, canary_percent),
             canary_started_at = CASE WHEN ?4 IS NOT NULL THEN
                 strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now') ELSE canary_started_at END,
             updated_at = strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now')
         WHERE id = ?1 AND NOT EXISTS (
               SELECT 1 FROM json_each(?5) selected
               WHERE NOT EXISTS (
                   SELECT 1 FROM wasm_revision_readiness r
                   JOIN cluster_nodes n ON n.id = r.node_id
                   WHERE n.id = selected.value AND r.sequence_id = ?2
                     AND julianday(r.ready_until) > julianday('now')
                     AND n.status = 'active' AND n.drain = 0 AND n.capabilities_withdrawn = 0
               )
           )",
        )
        .bind(release.id.to_string())
        .bind(release.candidate_sequence_id.to_string())
        .bind(next.as_str())
        .bind(canary_percent.map(i64::from))
        .bind(serde_json::to_string(executors)?)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    async fn cas_release_target(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        target: Option<&orch8_types::release::ReleaseTarget>,
    ) -> Result<bool, StorageError> {
        use super::releases::matches_locked_release;

        let storage = self;

        if matches!(
            release.state,
            ReleaseState::Promoted | ReleaseState::RolledBack
        ) {
            return Ok(false);
        }
        let mut tx = begin_immediate(&storage.pool).await?;
        if !matches_locked_release(&mut tx, release).await? {
            tx.rollback().await?;
            return Ok(false);
        }

        let result =
            sqlx::query("UPDATE workflow_releases SET target = ?2, updated_at = ?3 WHERE id = ?1")
                .bind(release.id.to_string())
                .bind(target.map(serde_json::to_string).transpose()?)
                .bind(ts(Utc::now()))
                .execute(&mut *tx)
                .await?;
        tx.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    async fn set_release_validation_summary(
        &self,
        id: Uuid,
        summary: &serde_json::Value,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
            "UPDATE workflow_releases SET validation_summary = ?2, updated_at = ?3 WHERE id = ?1",
        )
        .bind(id.to_string())
        .bind(serde_json::to_string(summary)?)
        .bind(ts(Utc::now()))
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn record_release_decision(
        &self,
        decision: &orch8_types::release::ReleaseDecision,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
            "INSERT INTO release_decisions
            (id, release_id, from_state, to_state, actor, reason, decided_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
        )
        .bind(decision.id.to_string())
        .bind(decision.release_id.to_string())
        .bind(decision.from_state.as_str())
        .bind(decision.to_state.as_str())
        .bind(&decision.actor)
        .bind(&decision.reason)
        .bind(ts(decision.decided_at))
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn list_release_decisions(
        &self,
        release_id: Uuid,
    ) -> Result<Vec<orch8_types::release::ReleaseDecision>, StorageError> {
        use super::releases::parse_uuid;

        let storage = self;

        let rows = sqlx::query(
            "SELECT id, release_id, from_state, to_state, actor, reason, decided_at
         FROM release_decisions WHERE release_id = ?1 ORDER BY decided_at ASC",
        )
        .bind(release_id.to_string())
        .fetch_all(&storage.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let from: String = row.get("from_state");
                let to: String = row.get("to_state");
                Ok(ReleaseDecision {
                    id: parse_uuid(row.get::<&str, _>("id"))?,
                    release_id: parse_uuid(row.get::<&str, _>("release_id"))?,
                    from_state: ReleaseState::from_str(&from).map_err(StorageError::Query)?,
                    to_state: ReleaseState::from_str(&to).map_err(StorageError::Query)?,
                    actor: row.get("actor"),
                    reason: row.get("reason"),
                    decided_at: parse_ts(row.get::<&str, _>("decided_at"))?,
                })
            })
            .collect()
    }

    async fn find_routing_release_for_sequence(
        &self,
        baseline_sequence_id: SequenceId,
    ) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError> {
        use super::releases::RELEASE_COLUMNS;
        use super::releases::row_to_release;

        let storage = self;

        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {RELEASE_COLUMNS} FROM workflow_releases
         WHERE baseline_sequence_id = ?1 AND state IN ('canary', 'promoted')
         ORDER BY created_at DESC LIMIT 1"
        )))
        .bind(baseline_sequence_id.as_uuid().to_string())
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref().map(row_to_release).transpose()
    }

    async fn replace_sequence(
        &self,
        old_id: SequenceId,
        new: &SequenceDefinition,
    ) -> Result<(), StorageError> {
        use super::sequences::create_on;
        use super::sequences::delete_on;

        let storage = self;

        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        let result = async {
            delete_on(&mut tx, old_id).await?;
            create_on(&mut tx, new).await
        }
        .await;
        super::finish_transaction(tx, result).await
    }

    // SQLite has no advisory-lock primitive, so `manifest_locks` (a real
    // table, tenant_id as PK) stands in for one. Poll-with-backoff until the
    // row can be inserted rather than blocking on a DB-level lock -- SQLite's
    // single-writer model means a long `BEGIN IMMEDIATE` hold here would
    // stall every other write on the connection, whereas polling only blocks
    // the caller of this specific method.
    async fn acquire_manifest_lock(
        &self,
        tenant_id: &str,
    ) -> Result<crate::ManifestLockGuard, StorageError> {
        const MAX_ATTEMPTS: u32 = 100;
        const POLL_INTERVAL_MS: u64 = 50;
        // A lock row whose release never ran (process crash, or runtime
        // shutdown before the spawned DELETE executed) would otherwise wedge
        // the tenant permanently — every future acquire would poll out and
        // hard-fail. Rows older than this are presumed abandoned and
        // reclaimed below. Well above any realistic manifest-publish hold.
        const STALE_AFTER: chrono::Duration = chrono::Duration::minutes(5);
        if let Err(e) =
            sqlx::query("DELETE FROM manifest_locks WHERE tenant_id = ?1 AND locked_at < ?2")
                .bind(tenant_id)
                .bind(helpers::ts(Utc::now() - STALE_AFTER))
                .execute(&self.pool)
                .await
        {
            tracing::warn!(
                error = %e,
                tenant_id = %tenant_id,
                "failed to reclaim stale sqlite manifest lock rows"
            );
        }
        for attempt in 0..MAX_ATTEMPTS {
            let locked_at = helpers::ts(Utc::now());
            let result =
                sqlx::query("INSERT INTO manifest_locks (tenant_id, locked_at) VALUES (?1, ?2)")
                    .bind(tenant_id)
                    .bind(&locked_at)
                    .execute(&self.pool)
                    .await;
            match result {
                Ok(_) => {
                    let pool = self.pool.clone();
                    let tenant_owned = tenant_id.to_string();
                    return Ok(crate::ManifestLockGuard::new(move || {
                        // `Drop` is synchronous, so the release has to be
                        // spawned. Guard against being dropped outside a
                        // runtime (spawn would panic); if the release never
                        // runs, the stale-row reclaim above heals the leak.
                        // The DELETE matches `locked_at` so a reclaimed-then-
                        // reacquired row is never deleted by the old holder.
                        if let Ok(handle) = tokio::runtime::Handle::try_current() {
                            handle.spawn(async move {
                                if let Err(e) = sqlx::query(
                                    "DELETE FROM manifest_locks WHERE tenant_id = ?1 AND locked_at = ?2",
                                )
                                .bind(&tenant_owned)
                                .bind(&locked_at)
                                .execute(&pool)
                                .await
                                {
                                    tracing::warn!(
                                        error = %e,
                                        tenant_id = %tenant_owned,
                                        "failed to release sqlite manifest lock row"
                                    );
                                }
                            });
                        } else {
                            tracing::warn!(
                                tenant_id = %tenant_owned,
                                "sqlite manifest lock guard dropped outside a tokio runtime; \
                                 lock row left for stale reclaim"
                            );
                        }
                    }));
                }
                Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                    if attempt + 1 == MAX_ATTEMPTS {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(POLL_INTERVAL_MS)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err(StorageError::Query(format!(
            "acquire_manifest_lock: timed out waiting for tenant {tenant_id}"
        )))
    }
}
