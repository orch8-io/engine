//! Native postgres implementation of `SequenceStore`.

use super::PostgresStorage;
use super::rows::SequenceRow;

use super::async_trait;
use super::releases;

use orch8_types::error::StorageError;
use orch8_types::ids::Namespace;
use orch8_types::ids::SequenceId;
use orch8_types::ids::TenantId;

use orch8_types::release::ReleaseDecision;
use orch8_types::release::ReleaseState;

use orch8_types::sequence::SequenceDefinition;
use sqlx::AssertSqlSafe;
use sqlx::Row;
use std::str::FromStr;
use uuid::Uuid;

#[async_trait]
impl crate::SequenceStore for PostgresStorage {
    async fn create_sequence(&self, seq: &SequenceDefinition) -> Result<(), StorageError> {
        use super::sequences::create_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
        create_on(&mut tx, seq).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn get_sequence(
        &self,
        id: SequenceId,
    ) -> Result<Option<SequenceDefinition>, StorageError> {
        use super::sequences::get_on;

        let store = self;

        let mut conn = store.pool.acquire().await?;
        get_on(&mut conn, id).await
    }

    async fn get_sequences(
        &self,
        ids: &[SequenceId],
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        let store = self;

        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<_> = ids.iter().map(|id| id.into_uuid()).collect();
        let rows = sqlx::query_as::<_, SequenceRow>(
        "SELECT id, tenant_id, namespace, name, definition, version, deprecated, status, created_at FROM sequences WHERE id = ANY($1)",
    )
    .bind(ids)
    .fetch_all(&store.pool)
    .await?;
        rows.into_iter().map(SequenceRow::into_definition).collect()
    }

    async fn get_sequence_by_name(
        &self,
        tenant_id: &TenantId,
        namespace: &Namespace,
        name: &str,
        version: Option<i32>,
    ) -> Result<Option<SequenceDefinition>, StorageError> {
        let store = self;

        let row = if let Some(v) = version {
            sqlx::query_as::<_, SequenceRow>(
            r"SELECT id, tenant_id, namespace, name, definition, version, deprecated, status, created_at
               FROM sequences
               WHERE tenant_id = $1 AND namespace = $2 AND name = $3 AND version = $4",
        )
        .bind(tenant_id.as_str())
        .bind(namespace.as_str())
        .bind(name)
        .bind(v)
        .fetch_optional(&store.pool)
        .await?
        } else {
            sqlx::query_as::<_, SequenceRow>(
            r"SELECT id, tenant_id, namespace, name, definition, version, deprecated, status, created_at
               FROM sequences
               WHERE tenant_id = $1 AND namespace = $2 AND name = $3 AND deprecated = false
               ORDER BY version DESC
               LIMIT 1",
        )
        .bind(tenant_id.as_str())
        .bind(namespace.as_str())
        .bind(name)
        .fetch_optional(&store.pool)
        .await?
        };
        row.map(SequenceRow::into_definition).transpose()
    }

    async fn list_sequence_versions(
        &self,
        tenant_id: &TenantId,
        namespace: &Namespace,
        name: &str,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        let store = self;

        let rows = sqlx::query_as::<_, SequenceRow>(
        r"SELECT id, tenant_id, namespace, name, definition, version, deprecated, status, created_at
          FROM sequences
          WHERE tenant_id = $1 AND namespace = $2 AND name = $3 AND deprecated = false
          ORDER BY version DESC",
    )
    .bind(tenant_id.as_str())
    .bind(namespace.as_str())
    .bind(name)
    .fetch_all(&store.pool)
    .await?;
        rows.into_iter().map(SequenceRow::into_definition).collect()
    }

    async fn list_sequences(
        &self,
        tenant_id: Option<&TenantId>,
        namespace: Option<&Namespace>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        let store = self;

        // NULL-safe filters: when a filter is None we use "true" so the row always
        // matches. Keeps a single prepared statement rather than six SQL variants.
        let tenant = tenant_id.map(orch8_types::TenantId::as_str);
        let ns = namespace.map(orch8_types::Namespace::as_str);

        let rows = sqlx::query_as::<_, SequenceRow>(
        r"SELECT id, tenant_id, namespace, name, definition, version, deprecated, status, created_at
          FROM sequences
          WHERE ($1::text IS NULL OR tenant_id = $1)
            AND ($2::text IS NULL OR namespace = $2)
          ORDER BY tenant_id, namespace, name, version DESC
          LIMIT $3 OFFSET $4",
    )
    .bind(tenant)
    .bind(ns)
    .bind(i64::from(limit))
    .bind(i64::from(offset))
    .fetch_all(&store.pool)
    .await?;
        rows.into_iter().map(SequenceRow::into_definition).collect()
    }

    async fn list_embed_visible_sequences(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        tenant_level: &crate::EmbedTenantLevel,
        limit: u32,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        let store = self;

        let (all, namespaces, names): (bool, Vec<String>, Vec<String>) = match tenant_level {
            crate::EmbedTenantLevel::None => (false, Vec::new(), Vec::new()),
            crate::EmbedTenantLevel::All => (true, Vec::new(), Vec::new()),
            crate::EmbedTenantLevel::Names(pairs) => (
                false,
                pairs.iter().map(|(ns, _)| ns.clone()).collect(),
                pairs.iter().map(|(_, name)| name.clone()).collect(),
            ),
        };
        let rows = sqlx::query_as::<_, SequenceRow>(
            r"SELECT DISTINCT ON (namespace, name)
                 id, tenant_id, namespace, name, definition, version, deprecated, status, created_at
          FROM sequences
          WHERE tenant_id = $1 AND deprecated = false
            AND (
                definition->>'sub_tenant' = $2
                OR (definition->>'sub_tenant' IS NULL AND (
                    (namespace = $3 AND definition->'embed'->>'gallery' = 'true')
                    OR $4
                    OR (namespace, name) IN (SELECT * FROM unnest($5::text[], $6::text[]))
                ))
            )
          ORDER BY namespace, name, version DESC
          LIMIT $7",
        )
        .bind(tenant_id.as_str())
        .bind(sub_tenant)
        .bind(orch8_types::sub_tenant::GALLERY_NAMESPACE)
        .bind(all)
        .bind(namespaces)
        .bind(names)
        .bind(i64::from(limit))
        .fetch_all(&store.pool)
        .await?;
        rows.into_iter().map(SequenceRow::into_definition).collect()
    }

    async fn count_sub_tenant_sequence_names(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
    ) -> Result<u64, StorageError> {
        let store = self;

        let n: i64 = sqlx::query_scalar(
            r"SELECT COUNT(*) FROM (
              SELECT DISTINCT namespace, name FROM sequences
              WHERE tenant_id = $1 AND definition->>'sub_tenant' = $2
          ) AS owned",
        )
        .bind(tenant_id.as_str())
        .bind(sub_tenant)
        .fetch_one(&store.pool)
        .await?;
        Ok(u64::try_from(n).unwrap_or(0))
    }

    async fn deprecate_sequence(&self, id: SequenceId) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("UPDATE sequences SET deprecated = TRUE WHERE id = $1")
            .bind(id.into_uuid())
            .execute(&store.pool)
            .await?;
        Ok(())
    }

    async fn update_sequence_status(
        &self,
        id: SequenceId,
        status: &str,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("UPDATE sequences SET status = $2 WHERE id = $1")
            .bind(id.into_uuid())
            .bind(status)
            .execute(&store.pool)
            .await?;
        Ok(())
    }

    async fn delete_sequence(&self, id: SequenceId) -> Result<(), StorageError> {
        use super::sequences::delete_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
        let result = delete_on(&mut tx, id).await;
        super::finish_transaction(tx, result).await
    }

    async fn replace_sequence(
        &self,
        old_id: SequenceId,
        new: &SequenceDefinition,
    ) -> Result<(), StorageError> {
        use super::sequences::create_on;
        use super::sequences::delete_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
        let result = async {
            delete_on(&mut tx, old_id).await?;
            create_on(&mut tx, new).await
        }
        .await;
        super::finish_transaction(tx, result).await
    }

    // `pg_advisory_lock` is session-scoped: only the connection that took it
    // can release it. Check out a dedicated connection from the pool and
    // hand it to the returned guard, which spawns the unlock + connection
    // return on `Drop` -- release is no longer the caller's responsibility
    // (closes M8: a panic or early return between acquire and release used
    // to strand the pooled connection permanently). Each acquire gets its
    // own connection rather than sharing one keyed by tenant in a map, so a
    // second concurrent acquire for the same tenant can no longer clobber
    // the first's entry -- it simply blocks on `pg_advisory_lock` (bounded
    // by the connection's `statement_timeout`, currently 30s) until the
    // first guard drops, which is the real mutual-exclusion semantics this
    // lock exists for.

    async fn create_release(
        &self,
        release: &orch8_types::release::WorkflowRelease,
    ) -> Result<(), StorageError> {
        use super::releases::policy_str;

        let store = self;

        sqlx::query(
            r"INSERT INTO workflow_releases
            (id, tenant_id, namespace, sequence_name, baseline_sequence_id, baseline_version,
             candidate_sequence_id, candidate_version, state, canary_percent, gates,
             in_flight_policy, validation_summary, canary_started_at, created_at, updated_at,
             target)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)",
        )
        .bind(release.id)
        .bind(release.tenant_id.as_str())
        .bind(release.namespace.as_str())
        .bind(&release.sequence_name)
        .bind(release.baseline_sequence_id.as_uuid())
        .bind(release.baseline_version)
        .bind(release.candidate_sequence_id.as_uuid())
        .bind(release.candidate_version)
        .bind(release.state.as_str())
        .bind(i16::from(release.canary_percent))
        .bind(serde_json::to_value(&release.gates)?)
        .bind(policy_str(release))
        .bind(&release.validation_summary)
        .bind(release.canary_started_at)
        .bind(release.created_at)
        .bind(release.updated_at)
        .bind(
            release
                .target
                .as_ref()
                .map(serde_json::to_value)
                .transpose()?,
        )
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn get_release(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError> {
        use super::releases::RELEASE_COLUMNS;
        use super::releases::row_to_release;

        let store = self;

        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {RELEASE_COLUMNS} FROM workflow_releases WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(&store.pool)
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

        let store = self;

        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT {RELEASE_COLUMNS} FROM workflow_releases
         WHERE ($1::text IS NULL OR tenant_id = $1)
         ORDER BY created_at DESC LIMIT $2"
        )))
        .bind(tenant_id.map(orch8_types::ids::TenantId::as_str))
        .bind(i64::from(limit))
        .fetch_all(&store.pool)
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

        let store = self;
        let filter = query;

        let mut qb = sqlx::QueryBuilder::new(format!(
            "SELECT {RELEASE_COLUMNS} FROM workflow_releases WHERE tenant_id = "
        ));
        qb.push_bind(tenant.as_str());
        if let Some((at, id)) = filter.before {
            qb.push(" AND (created_at, id) < (")
                .push_bind(at)
                .push(", ")
                .push_bind(id)
                .push(")");
        }
        if let Some(state) = filter.state {
            qb.push(" AND state = ").push_bind(state.as_str());
        }
        for term in &filter.terms {
            qb.push(" AND strpos(translate(concat_ws(chr(10), sequence_name, namespace, id::text, baseline_sequence_id::text, candidate_sequence_id::text, 'v' || baseline_version, 'v' || candidate_version), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), ").push_bind(term.as_str()).push(") > 0");
        }
        qb.push(" ORDER BY created_at DESC, id DESC LIMIT ")
            .push_bind(i64::from(limit));
        let rows = qb.build().fetch_all(&store.pool).await?;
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
        let store = self;

        let result = sqlx::query(
            r"UPDATE workflow_releases
          SET state = $3,
              canary_percent = COALESCE($4, canary_percent),
              canary_started_at = COALESCE($5, canary_started_at),
              updated_at = NOW()
          WHERE id = $1 AND state = $2",
        )
        .bind(id)
        .bind(expected.as_str())
        .bind(next.as_str())
        .bind(canary_percent.map(i16::from))
        .bind(canary_started_at)
        .execute(&store.pool)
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

        let store = self;

        let mut tx = store.pool.begin().await?;
        if !matches_locked_release(&mut tx, release).await? {
            tx.rollback().await?;
            return Ok(false);
        }

        // Keep node state and proof rows stable until the release transaction commits.
        let locked_executors: Vec<Uuid> = sqlx::query_scalar(
            "SELECT n.id FROM cluster_nodes n
         JOIN wasm_revision_readiness r ON r.node_id = n.id AND r.sequence_id = $1
         WHERE n.id = ANY($2) ORDER BY n.id FOR SHARE OF n, r",
        )
        .bind(release.candidate_sequence_id.into_uuid())
        .bind(executors)
        .fetch_all(&mut *tx)
        .await?;
        if locked_executors.len()
            != executors
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
        {
            tx.rollback().await?;
            return Ok(false);
        }

        let result = sqlx::query(
        "WITH checked AS MATERIALIZED (SELECT clock_timestamp() AS now)
         UPDATE workflow_releases
         SET state = $2,
             canary_percent = COALESCE($3, canary_percent),
             canary_started_at = CASE WHEN $3 IS NOT NULL THEN checked.now ELSE canary_started_at END,
             updated_at = checked.now
         FROM checked
         WHERE id = $1 AND NOT EXISTS (
             SELECT 1 FROM unnest($5::uuid[]) AS selected(node_id)
             WHERE NOT EXISTS (
                 SELECT 1 FROM wasm_revision_readiness r JOIN cluster_nodes n ON n.id = r.node_id
                 WHERE n.id = selected.node_id AND r.sequence_id = $4 AND r.ready_until > checked.now
                   AND n.status = 'active' AND NOT n.drain AND NOT n.capabilities_withdrawn
             )
         )",
    )
    .bind(release.id)
    .bind(next.as_str())
    .bind(canary_percent.map(i16::from))
    .bind(release.candidate_sequence_id.into_uuid())
    .bind(executors)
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

        let store = self;

        if matches!(
            release.state,
            ReleaseState::Promoted | ReleaseState::RolledBack
        ) {
            return Ok(false);
        }
        let mut tx = store.pool.begin().await?;
        if !matches_locked_release(&mut tx, release).await? {
            tx.rollback().await?;
            return Ok(false);
        }

        let result = sqlx::query(
        "UPDATE workflow_releases SET target = $2, updated_at = clock_timestamp() WHERE id = $1",
    )
    .bind(release.id)
    .bind(target.map(serde_json::to_value).transpose()?)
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
        let store = self;

        sqlx::query(
        "UPDATE workflow_releases SET validation_summary = $2, updated_at = NOW() WHERE id = $1",
    )
    .bind(id)
    .bind(summary)
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn record_release_decision(
        &self,
        decision: &orch8_types::release::ReleaseDecision,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
            r"INSERT INTO release_decisions
            (id, release_id, from_state, to_state, actor, reason, decided_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(decision.id)
        .bind(decision.release_id)
        .bind(decision.from_state.as_str())
        .bind(decision.to_state.as_str())
        .bind(&decision.actor)
        .bind(&decision.reason)
        .bind(decision.decided_at)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn list_release_decisions(
        &self,
        release_id: Uuid,
    ) -> Result<Vec<orch8_types::release::ReleaseDecision>, StorageError> {
        let store = self;

        let rows = sqlx::query(
            r"SELECT id, release_id, from_state, to_state, actor, reason, decided_at
          FROM release_decisions WHERE release_id = $1 ORDER BY decided_at ASC",
        )
        .bind(release_id)
        .fetch_all(&store.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let from: String = row.get("from_state");
                let to: String = row.get("to_state");
                Ok(ReleaseDecision {
                    id: row.get("id"),
                    release_id: row.get("release_id"),
                    from_state: ReleaseState::from_str(&from).map_err(StorageError::Query)?,
                    to_state: ReleaseState::from_str(&to).map_err(StorageError::Query)?,
                    actor: row.get("actor"),
                    reason: row.get("reason"),
                    decided_at: row.get("decided_at"),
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

        let store = self;

        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {RELEASE_COLUMNS} FROM workflow_releases
         WHERE baseline_sequence_id = $1 AND state IN ('canary', 'promoted')
         ORDER BY created_at DESC LIMIT 1"
        )))
        .bind(baseline_sequence_id.as_uuid())
        .fetch_optional(&store.pool)
        .await?;
        row.as_ref().map(row_to_release).transpose()
    }

    async fn acquire_manifest_lock(
        &self,
        tenant_id: &str,
    ) -> Result<crate::ManifestLockGuard, StorageError> {
        let mut conn = self.pool.acquire().await?;
        // hashtextextended: 64-bit key — the 32-bit hashtext() could falsely
        // serialize two tenants whose ids hash-collide.
        sqlx::query("SELECT pg_advisory_lock(hashtextextended($1, 0))")
            .bind(tenant_id)
            .execute(&mut *conn)
            .await?;
        let tenant_owned = tenant_id.to_string();
        Ok(crate::ManifestLockGuard::new(move || {
            // `Drop` is synchronous, so the unlock has to be spawned. Guard
            // against being dropped outside a runtime (spawn would panic);
            // if the unlock never runs, the pooled connection still holds
            // the session lock until it is recycled, then it clears.
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    if let Err(e) = sqlx::query("SELECT pg_advisory_unlock(hashtextextended($1, 0))")
                        .bind(&tenant_owned)
                        .execute(&mut *conn)
                        .await
                    {
                        tracing::warn!(
                            error = %e,
                            tenant_id = %tenant_owned,
                            "failed to release manifest advisory lock; it will clear when the connection resets"
                        );
                    }
                    // `conn` drops here either way, returning it to the pool.
                });
            } else {
                tracing::warn!(
                    tenant_id = %tenant_owned,
                    "manifest lock guard dropped outside a tokio runtime; \
                     advisory lock clears when the connection is recycled"
                );
            }
        }))
    }
}
