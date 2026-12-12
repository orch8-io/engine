//! Native sqlite implementation of `AdminStore`.

use super::SqliteStorage;
use super::approval_tokens::sortable_ts;
use super::helpers::begin_immediate;
use super::helpers::parse_ts;
use super::helpers::parse_ts_opt;
use super::helpers::parse_uuid;
use super::helpers::row_to_audit;
use super::helpers::row_to_instance;
use super::helpers::ts;
use orch8_types::api_key::ApiKeyMetadata;
use orch8_types::api_key::ApiKeyRecord;
use orch8_types::credential::CredentialDef;
use orch8_types::credential::CredentialKind;
use orch8_types::plugin::PluginDef;
use orch8_types::plugin::PluginType;
use orch8_types::trigger::TriggerDef;
use orch8_types::trigger::TriggerPollState;
use orch8_types::trigger::TriggerType;

use super::async_trait;

use super::helpers;

use chrono::DateTime;
use chrono::Utc;

use orch8_types::alert::AlertRuleState;

use orch8_types::circuit_breaker::BreakerState;
use orch8_types::circuit_breaker::CircuitBreakerState;

use orch8_types::error::StorageError;

use orch8_types::ids::InstanceId;
use orch8_types::ids::Namespace;
use orch8_types::ids::SequenceId;
use orch8_types::ids::TenantId;
use orch8_types::instance::InstanceState;
use orch8_types::instance::Priority;
use orch8_types::instance::TaskInstance;

use orch8_types::rollback::DEFAULT_MIN_SAMPLES;

use orch8_types::session::SessionExecutionSummary;

use orch8_types::session::SessionSummary;

use sqlx::AssertSqlSafe;
use sqlx::QueryBuilder;
use sqlx::Row;

use uuid::Uuid;

#[async_trait]
impl crate::AdminStore for SqliteStorage {
    // === Sessions ===

    async fn create_session(
        &self,
        session: &orch8_types::session::Session,
    ) -> Result<(), StorageError> {
        use super::helpers::ts;
        let storage = self;
        let s = session;

        sqlx::query("INSERT INTO sessions (id,tenant_id,session_key,data,state,created_at,updated_at,expires_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)")
        .bind(s.id.to_string())
        .bind(s.tenant_id.as_str())
        .bind(&s.session_key)
        .bind(serde_json::to_string(&s.data)?)
        .bind(s.state.to_string())
        .bind(ts(s.created_at))
        .bind(ts(s.updated_at))
        .bind(s.expires_at.map(ts))
        .execute(&storage.pool).await?;
        Ok(())
    }

    async fn get_session(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::session::Session>, StorageError> {
        use super::helpers::row_to_session;
        let storage = self;

        let row = sqlx::query("SELECT * FROM sessions WHERE id=?1")
            .bind(id.to_string())
            .fetch_optional(&storage.pool)
            .await?;
        row.as_ref().map(row_to_session).transpose()
    }

    async fn get_session_by_key(
        &self,
        tenant_id: &TenantId,
        session_key: &str,
    ) -> Result<Option<orch8_types::session::Session>, StorageError> {
        use super::helpers::row_to_session;
        let storage = self;

        let row = sqlx::query("SELECT * FROM sessions WHERE tenant_id=?1 AND session_key=?2")
            .bind(tenant_id.as_str())
            .bind(session_key)
            .fetch_optional(&storage.pool)
            .await?;
        row.as_ref().map(row_to_session).transpose()
    }

    async fn list_session_summaries(
        &self,
        tenant_id: &TenantId,
        before: Option<Uuid>,
        search: Option<&str>,
        state: Option<orch8_types::session::SessionState>,
        limit: u32,
    ) -> Result<Vec<orch8_types::session::SessionSummary>, StorageError> {
        let storage = self;

        let mut query = QueryBuilder::new(
            "SELECT id, tenant_id, session_key, state, created_at, updated_at, expires_at FROM sessions WHERE tenant_id = ",
        );
        query.push_bind(tenant_id.as_str());
        if let Some(before) = before {
            query.push(" AND id < ").push_bind(before.to_string());
        }
        if let Some(search) = search {
            query
                .push(" AND instr(session_key, ")
                .push_bind(search)
                .push(") > 0");
        }
        if let Some(state) = state {
            query.push(" AND state = ").push_bind(state.to_string());
        }
        let rows = query
            .push(" ORDER BY id DESC LIMIT ")
            .push_bind(i64::from(limit))
            .build()
            .fetch_all(&storage.pool)
            .await?;
        rows.iter()
            .map(|row| {
                Ok(SessionSummary {
                    id: parse_uuid(row.try_get("id")?)?,
                    tenant_id: TenantId::unchecked(row.try_get::<String, _>("tenant_id")?),
                    session_key: row.try_get("session_key")?,
                    state: row
                        .try_get::<&str, _>("state")?
                        .parse()
                        .map_err(StorageError::Query)?,
                    created_at: parse_ts(row.try_get("created_at")?)?,
                    updated_at: parse_ts(row.try_get("updated_at")?)?,
                    expires_at: parse_ts_opt(row.try_get("expires_at")?)?,
                })
            })
            .collect()
    }

    async fn update_session_data(
        &self,
        id: Uuid,
        data: &serde_json::Value,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("UPDATE sessions SET data=?2, updated_at=?3 WHERE id=?1")
            .bind(id.to_string())
            .bind(serde_json::to_string(data)?)
            .bind(ts(Utc::now()))
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn update_session_state(
        &self,
        id: Uuid,
        state: orch8_types::session::SessionState,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("UPDATE sessions SET state=?2, updated_at=?3 WHERE id=?1")
            .bind(id.to_string())
            .bind(state.to_string())
            .bind(ts(Utc::now()))
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn list_session_execution_summaries(
        &self,
        filter: &orch8_types::session::SessionExecutionFilter<'_>,
    ) -> Result<Vec<orch8_types::session::SessionExecutionSummary>, StorageError> {
        let store = self;

        let mut query = QueryBuilder::new(
            "SELECT id, sequence_id, tenant_id, session_id, namespace, state, priority, created_at, updated_at FROM task_instances WHERE tenant_id = ",
        );
        query.push_bind(filter.tenant_id.as_str());
        query
            .push(" AND session_id = ")
            .push_bind(filter.session_id.to_string());
        if let Some(before) = filter.before {
            query.push(" AND id < ").push_bind(before.to_string());
        }
        if let Some(state) = filter.state {
            query.push(" AND state = ").push_bind(state.to_string());
        }
        for term in filter.terms {
            query
                .push(" AND instr(lower(id || ' ' || sequence_id || ' ' || namespace), ")
                .push_bind(term.as_str())
                .push(") > 0");
        }
        let rows = query
            .push(" ORDER BY id DESC LIMIT ")
            .push_bind(i64::from(filter.limit))
            .build()
            .fetch_all(&store.pool)
            .await?;
        rows.iter()
            .map(|row| {
                Ok(SessionExecutionSummary {
                    id: InstanceId::from_uuid(parse_uuid(row.try_get("id")?)?),
                    sequence_id: SequenceId::from_uuid(parse_uuid(row.try_get("sequence_id")?)?),
                    tenant_id: TenantId::unchecked(row.try_get::<String, _>("tenant_id")?),
                    session_id: parse_uuid(row.try_get("session_id")?)?,
                    namespace: Namespace::new(row.try_get::<String, _>("namespace")?),
                    state: row
                        .try_get::<&str, _>("state")?
                        .parse::<InstanceState>()
                        .map_err(StorageError::Query)?,
                    priority: Priority::try_from(row.try_get::<i16, _>("priority")?)
                        .map_err(StorageError::Query)?,
                    created_at: parse_ts(row.try_get("created_at")?)?,
                    updated_at: parse_ts(row.try_get("updated_at")?)?,
                })
            })
            .collect()
    }

    async fn list_session_instances(
        &self,
        session_id: Uuid,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        let storage = self;

        let rows =
            sqlx::query("SELECT * FROM task_instances WHERE session_id=?1 ORDER BY created_at, id")
                .bind(session_id.to_string())
                .fetch_all(&storage.pool)
                .await?;
        rows.iter().map(row_to_instance).collect()
    }

    // === Plugins ===

    async fn create_plugin(
        &self,
        plugin: &orch8_types::plugin::PluginDef,
    ) -> Result<(), StorageError> {
        let store = self;

        let config_str = plugin.config.to_string();
        let created = plugin.created_at.to_rfc3339();
        let updated = plugin.updated_at.to_rfc3339();
        sqlx::query(
        r"INSERT INTO plugins (name, plugin_type, source, tenant_id, enabled, config, description, created_at, updated_at)
          VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
    )
    .bind(&plugin.name)
    .bind(plugin.plugin_type.to_string())
    .bind(&plugin.source)
    .bind(&plugin.tenant_id)
    .bind(plugin.enabled)
    .bind(&config_str)
    .bind(&plugin.description)
    .bind(&created)
    .bind(&updated)
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn get_plugin(
        &self,
        tenant_id: Option<&TenantId>,
        name: &str,
    ) -> Result<Option<orch8_types::plugin::PluginDef>, StorageError> {
        const AMBIGUOUS: &str =
            "plugin alias is shared by multiple private tenants; select a tenant";

        use orch8_types::error::StorageError;
        let store = self;

        if let Some(tenant) = tenant_id {
            let row: Option<PluginRow> = sqlx::query_as(
            r"SELECT name, plugin_type, source, tenant_id, enabled, config, description, created_at, updated_at
              FROM plugins WHERE name = ?1 AND (tenant_id = ?2 OR tenant_id = '')
              ORDER BY (tenant_id = ?2) DESC LIMIT 1",
        ).bind(name).bind(tenant.as_str()).fetch_optional(&store.pool).await?;
            return row.map(PluginRow::into_plugin).transpose();
        }
        let rows: Vec<PluginRow> = sqlx::query_as(
        r"SELECT name, plugin_type, source, tenant_id, enabled, config, description, created_at, updated_at
          FROM plugins WHERE name = ?1 ORDER BY (tenant_id = '') DESC, tenant_id LIMIT 2",
    ).bind(name).fetch_all(&store.pool).await?;
        if rows.len() > 1 && !rows[0].tenant_id.is_empty() {
            return Err(StorageError::Conflict(AMBIGUOUS.into()));
        }
        rows.into_iter()
            .next()
            .map(PluginRow::into_plugin)
            .transpose()
    }

    async fn list_plugins(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<orch8_types::plugin::PluginDef>, StorageError> {
        let store = self;

        let rows: Vec<PluginRow> = match tenant_id {
        Some(tid) => {
            sqlx::query_as(
                r"SELECT name, plugin_type, source, tenant_id, enabled, config, description, created_at, updated_at
                  FROM plugins WHERE tenant_id = ?1 OR (tenant_id = '' AND NOT EXISTS (
                    SELECT 1 FROM plugins tenant_plugin WHERE tenant_plugin.tenant_id = ?1 AND tenant_plugin.name = plugins.name
                  )) ORDER BY name",
            )
            .bind(tid.as_str())
            .fetch_all(&store.pool)
            .await?
        }
        None => {
            sqlx::query_as(
                r"SELECT name, plugin_type, source, tenant_id, enabled, config, description, created_at, updated_at
                  FROM plugins ORDER BY name, tenant_id",
            )
            .fetch_all(&store.pool)
            .await?
        }
    };
        rows.into_iter()
            .map(PluginRow::into_plugin)
            .collect::<Result<Vec<_>, _>>()
    }

    async fn update_plugin(
        &self,
        plugin: &orch8_types::plugin::PluginDef,
    ) -> Result<(), StorageError> {
        let store = self;

        let config_str = plugin.config.to_string();
        let now = chrono::Utc::now().to_rfc3339();
        sqlx::query(
            r"UPDATE plugins SET plugin_type=?2, source=?3, enabled=?5,
          config=?6, description=?7, updated_at=?8
          WHERE name=?1 AND tenant_id=?4",
        )
        .bind(&plugin.name)
        .bind(plugin.plugin_type.to_string())
        .bind(&plugin.source)
        .bind(&plugin.tenant_id)
        .bind(plugin.enabled)
        .bind(&config_str)
        .bind(&plugin.description)
        .bind(&now)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn delete_plugin(&self, name: &str) -> Result<(), StorageError> {
        if let Some(plugin) = self.get_plugin(None, name).await? {
            self.delete_plugin_exact(&plugin.tenant_id, name).await?;
        }
        Ok(())
    }

    async fn delete_plugin_exact(&self, tenant_id: &str, name: &str) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("DELETE FROM plugins WHERE name = ?1 AND tenant_id = ?2")
            .bind(name)
            .bind(tenant_id)
            .execute(&store.pool)
            .await?;
        Ok(())
    }

    // === Triggers ===

    async fn create_trigger(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
    ) -> Result<(), StorageError> {
        let store = self;

        let config_str = trigger.config.to_string();
        let created = trigger.created_at.to_rfc3339();
        let updated = trigger.updated_at.to_rfc3339();
        sqlx::query(
        r"INSERT INTO triggers (slug, sequence_name, version, tenant_id, namespace, enabled, secret, trigger_type, config, created_at, updated_at)
          VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
    )
    .bind(&trigger.slug)
    .bind(&trigger.sequence_name)
    .bind(trigger.version)
    .bind(trigger.tenant_id.as_str())
    .bind(&trigger.namespace)
    .bind(trigger.enabled)
    .bind(trigger.secret.as_ref().map(|s| s.expose().to_string()))
    .bind(trigger.trigger_type.to_string())
    .bind(&config_str)
    .bind(&created)
    .bind(&updated)
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn get_trigger(
        &self,
        tenant_id: Option<&TenantId>,
        slug: &str,
    ) -> Result<Option<orch8_types::trigger::TriggerDef>, StorageError> {
        let store = self;

        let row: Option<TriggerRow> = match tenant_id {
        Some(tid) => {
            sqlx::query_as(
                r"SELECT slug, sequence_name, version, tenant_id, namespace, enabled, secret, trigger_type, config, created_at, updated_at
                  FROM triggers WHERE slug = ?1 AND tenant_id = ?2",
            )
            .bind(slug)
            .bind(tid.as_str())
            .fetch_optional(&store.pool)
            .await?
        }
        None => {
            sqlx::query_as(
                r"SELECT slug, sequence_name, version, tenant_id, namespace, enabled, secret, trigger_type, config, created_at, updated_at
                  FROM triggers WHERE slug = ?1",
            )
            .bind(slug)
            .fetch_optional(&store.pool)
            .await?
        }
    };
        row.map(TriggerRow::into_trigger).transpose()
    }

    async fn list_triggers(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::trigger::TriggerDef>, StorageError> {
        let store = self;

        let cap = limit.min(1000) as i64;
        let rows: Vec<TriggerRow> = match tenant_id {
        Some(tid) => {
            sqlx::query_as(
                r"SELECT slug, sequence_name, version, tenant_id, namespace, enabled, secret, trigger_type, config, created_at, updated_at
                  FROM triggers WHERE tenant_id = ?1 ORDER BY created_at LIMIT ?2",
            )
            .bind(tid.as_str())
            .bind(cap)
            .fetch_all(&store.pool)
            .await?
        }
        None => {
            sqlx::query_as(
                r"SELECT slug, sequence_name, version, tenant_id, namespace, enabled, secret, trigger_type, config, created_at, updated_at
                  FROM triggers ORDER BY created_at LIMIT ?1",
            )
            .bind(cap)
            .fetch_all(&store.pool)
            .await?
        }
    };
        rows.into_iter()
            .map(TriggerRow::into_trigger)
            .collect::<Result<Vec<_>, _>>()
    }

    async fn list_trigger_inventory(
        &self,
        tenant: &TenantId,
        after: Option<&str>,
        search: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::trigger::TriggerInventoryEntry>, StorageError> {
        let store = self;

        let rows = sqlx::query_as::<_, crate::TriggerInventoryRow>(
            r"SELECT slug, sequence_name, version, tenant_id, namespace, enabled, trigger_type,
                  created_at, updated_at, secret IS NOT NULL AS secret_field_present
                  FROM triggers
                  WHERE tenant_id = ?1 AND slug COLLATE BINARY > ?2
                  AND (?3 IS NULL OR instr(slug, ?3) > 0 OR instr(sequence_name, ?3) > 0
                       OR instr(namespace, ?3) > 0 OR instr(trigger_type, ?3) > 0)
                  ORDER BY slug COLLATE BINARY LIMIT ?4",
        )
        .bind(tenant.as_str())
        .bind(after.unwrap_or_default())
        .bind(search)
        .bind(i64::from(limit.min(201)))
        .fetch_all(&store.pool)
        .await?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    async fn list_all_triggers(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<orch8_types::trigger::TriggerDef>, StorageError> {
        let store = self;

        let rows: Vec<TriggerRow> = match tenant_id {
        Some(tid) => {
            sqlx::query_as(
                r"SELECT slug, sequence_name, version, tenant_id, namespace, enabled, secret, trigger_type, config, created_at, updated_at
                  FROM triggers WHERE tenant_id = ?1 ORDER BY created_at",
            )
            .bind(tid.as_str())
            .fetch_all(&store.pool)
            .await?
        }
        None => {
            sqlx::query_as(
                r"SELECT slug, sequence_name, version, tenant_id, namespace, enabled, secret, trigger_type, config, created_at, updated_at
                  FROM triggers ORDER BY created_at",
            )
            .fetch_all(&store.pool)
            .await?
        }
    };
        rows.into_iter()
            .map(TriggerRow::into_trigger)
            .collect::<Result<Vec<_>, _>>()
    }

    async fn update_trigger(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
    ) -> Result<(), StorageError> {
        let store = self;

        let config_str = trigger.config.to_string();
        let now = chrono::Utc::now().to_rfc3339();
        sqlx::query(
            r"UPDATE triggers SET sequence_name=?2, version=?3, tenant_id=?4, namespace=?5,
          enabled=?6, secret=?7, trigger_type=?8, config=?9, updated_at=?10
          WHERE slug=?1",
        )
        .bind(&trigger.slug)
        .bind(&trigger.sequence_name)
        .bind(trigger.version)
        .bind(trigger.tenant_id.as_str())
        .bind(&trigger.namespace)
        .bind(trigger.enabled)
        .bind(trigger.secret.as_ref().map(|s| s.expose().to_string()))
        .bind(trigger.trigger_type.to_string())
        .bind(&config_str)
        .bind(&now)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn update_trigger_cas(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let config_str = trigger.config.to_string();
        let next = expected_updated_at
            .checked_add_signed(chrono::TimeDelta::microseconds(1))
            .ok_or_else(|| StorageError::Conflict("trigger revision cannot advance".into()))?;
        let now = chrono::Utc::now().max(next).to_rfc3339();
        let result = sqlx::query(
            r"UPDATE triggers SET sequence_name=?2, version=?3, tenant_id=?4, namespace=?5,
          enabled=?6, secret=?7, trigger_type=?8, config=?9, updated_at=?10
          WHERE slug=?1 AND tenant_id=?4 AND updated_at=?11 AND created_at=?12",
        )
        .bind(&trigger.slug)
        .bind(&trigger.sequence_name)
        .bind(trigger.version)
        .bind(trigger.tenant_id.as_str())
        .bind(&trigger.namespace)
        .bind(trigger.enabled)
        .bind(trigger.secret.as_ref().map(|s| s.expose().to_string()))
        .bind(trigger.trigger_type.to_string())
        .bind(&config_str)
        .bind(&now)
        .bind(expected_updated_at.to_rfc3339())
        .bind(trigger.created_at.to_rfc3339())
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }
    async fn delete_trigger_cas(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
    ) -> Result<bool, StorageError> {
        let store = self;

        let mut tx = store.pool.begin().await?;
        let result = sqlx::query(
        "DELETE FROM triggers WHERE slug=?1 AND tenant_id=?2 AND created_at=?3 AND updated_at=?4",
    )
    .bind(&trigger.slug)
    .bind(trigger.tenant_id.as_str())
    .bind(trigger.created_at.to_rfc3339())
    .bind(trigger.updated_at.to_rfc3339())
    .execute(&mut *tx)
    .await?;
        if result.rows_affected() == 1 {
            sqlx::query("DELETE FROM trigger_poll_state WHERE slug = ?1")
                .bind(&trigger.slug)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    async fn delete_trigger(&self, slug: &str) -> Result<(), StorageError> {
        let store = self;

        // Remove poll state first so a polling trigger never leaves an orphaned
        // cursor behind (SQLite schema declares no FK cascade for this table).
        // Both deletes run in one transaction so a concurrent
        // `upsert_trigger_poll_state` landing between them can't re-create the
        // poll-state row after its trigger is gone, and a mid-operation failure
        // can't leave partial state.
        let mut tx = store.pool.begin().await?;
        sqlx::query("DELETE FROM trigger_poll_state WHERE slug = ?1")
            .bind(slug)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM triggers WHERE slug = ?1")
            .bind(slug)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn claim_webhook_nonce(
        &self,
        slug: &str,
        nonce: &str,
        expires_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let mut tx = store.pool.begin().await?;
        // Bound cleanup work on the request path. The upsert below still reclaims
        // the current nonce when its previous claim has expired.
        sqlx::query(
            r"DELETE FROM webhook_replay_nonces WHERE rowid IN (
              SELECT rowid FROM webhook_replay_nonces
              WHERE expires_at <= ?1 LIMIT 100
          )",
        )
        .bind(chrono::Utc::now().to_rfc3339())
        .execute(&mut *tx)
        .await?;
        let result = sqlx::query(
            r"INSERT INTO webhook_replay_nonces (trigger_slug, nonce, expires_at)
          VALUES (?1, ?2, ?3)
          ON CONFLICT (trigger_slug, nonce) DO UPDATE
          SET expires_at = excluded.expires_at
          WHERE webhook_replay_nonces.expires_at <= ?4",
        )
        .bind(slug)
        .bind(nonce)
        .bind(expires_at.to_rfc3339())
        .bind(chrono::Utc::now().to_rfc3339())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    async fn create_approval_tokens(
        &self,
        tokens: &[orch8_types::approval_link::ApprovalActionToken],
    ) -> Result<(), StorageError> {
        use super::approval_tokens::sortable_ts;

        let store = self;

        let mut tx = begin_immediate(&store.pool).await?;
        let cutoff = sortable_ts(Utc::now() - chrono::Duration::days(7));
        sqlx::query(
            r"DELETE FROM approval_action_tokens WHERE token_hash IN (
              SELECT token_hash FROM approval_action_tokens WHERE expires_at < ?1 LIMIT 100)",
        )
        .bind(cutoff)
        .execute(&mut *tx)
        .await?;
        for t in tokens {
            sqlx::query(
                r"INSERT INTO approval_action_tokens
              (token_hash, tenant_id, instance_id, block_id, choice, channel, recipient,
               verify_secret_ref, created_at, expires_at, used_at)
              VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            )
            .bind(&t.token_hash)
            .bind(t.tenant_id.as_str())
            .bind(t.instance_id.into_uuid().to_string())
            .bind(t.block_id.as_str())
            .bind(&t.choice)
            .bind(t.channel.as_str())
            .bind(&t.recipient)
            .bind(&t.verify_secret_ref)
            .bind(sortable_ts(t.created_at))
            .bind(sortable_ts(t.expires_at))
            .bind(t.used_at.map(sortable_ts))
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn get_approval_token(
        &self,
        token_hash: &str,
    ) -> Result<Option<orch8_types::approval_link::ApprovalActionToken>, StorageError> {
        use super::approval_tokens::row_to_token;

        let store = self;

        let row = sqlx::query("SELECT * FROM approval_action_tokens WHERE token_hash = ?1")
            .bind(token_hash)
            .fetch_optional(&store.pool)
            .await?;
        row.as_ref().map(row_to_token).transpose()
    }

    async fn consume_approval_token(
        &self,
        token_hash: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<orch8_types::approval_link::ApprovalActionToken>, StorageError> {
        use super::approval_tokens::row_to_token;
        use super::approval_tokens::sortable_ts;

        let store = self;

        let mut tx = begin_immediate(&store.pool).await?;
        let row = sqlx::query("SELECT * FROM approval_action_tokens WHERE token_hash = ?1")
            .bind(token_hash)
            .fetch_optional(&mut *tx)
            .await?;
        let Some(row) = row else {
            tx.rollback().await?;
            return Ok(None);
        };
        let mut token = row_to_token(&row)?;
        if token.used_at.is_some() || token.expires_at <= now {
            tx.rollback().await?;
            return Ok(None);
        }
        let used = sortable_ts(now);
        sqlx::query(
            r"UPDATE approval_action_tokens SET used_at = ?3
          WHERE instance_id = ?1 AND block_id = ?2 AND used_at IS NULL",
        )
        .bind(token.instance_id.into_uuid().to_string())
        .bind(token.block_id.as_str())
        .bind(&used)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        token.used_at = Some(now);
        Ok(Some(token))
    }

    async fn has_live_approval_tokens(
        &self,
        instance_id: orch8_types::ids::InstanceId,
        block_id: &orch8_types::ids::BlockId,
        channel: orch8_types::approval_link::ApprovalChannel,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let rows = sqlx::query(
            r"SELECT expires_at FROM approval_action_tokens
          WHERE instance_id = ?1 AND block_id = ?2 AND channel = ?3 AND used_at IS NULL",
        )
        .bind(instance_id.into_uuid().to_string())
        .bind(block_id.as_str())
        .bind(channel.as_str())
        .fetch_all(&store.pool)
        .await?;
        for r in rows {
            if parse_ts(&r.try_get::<String, _>("expires_at")?)? > now {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn create_progress_share(
        &self,
        share: &orch8_types::progress_share::ProgressShare,
    ) -> Result<(), StorageError> {
        let store = self;
        let s = share;

        sqlx::query(
        r"INSERT INTO progress_shares
          (id, token_hash, tenant_id, instance_id, allowed_fields, created_at, expires_at, revoked_at)
          VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
    )
    .bind(s.id.to_string())
    .bind(&s.token_hash)
    .bind(s.tenant_id.as_str())
    .bind(s.instance_id.into_uuid().to_string())
    .bind(serde_json::to_string(&s.allowed_fields)?)
    .bind(sortable_ts(s.created_at))
    .bind(sortable_ts(s.expires_at))
    .bind(s.revoked_at.map(sortable_ts))
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn get_progress_share_by_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<orch8_types::progress_share::ProgressShare>, StorageError> {
        use super::progress_shares::row_to_share;

        let store = self;

        let row = sqlx::query("SELECT * FROM progress_shares WHERE token_hash = ?1")
            .bind(token_hash)
            .fetch_optional(&store.pool)
            .await?;
        row.as_ref().map(row_to_share).transpose()
    }

    async fn list_progress_shares(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        instance_id: orch8_types::ids::InstanceId,
    ) -> Result<Vec<orch8_types::progress_share::ProgressShare>, StorageError> {
        use super::progress_shares::row_to_share;

        let store = self;

        let rows = sqlx::query(
            r"SELECT * FROM progress_shares WHERE tenant_id = ?1 AND instance_id = ?2
          ORDER BY created_at DESC LIMIT 100",
        )
        .bind(tenant_id.as_str())
        .bind(instance_id.into_uuid().to_string())
        .fetch_all(&store.pool)
        .await?;
        rows.iter().map(row_to_share).collect()
    }

    async fn revoke_progress_share(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        instance_id: orch8_types::ids::InstanceId,
        share_id: uuid::Uuid,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let res = sqlx::query(
            r"UPDATE progress_shares SET revoked_at = ?4
          WHERE id = ?1 AND tenant_id = ?2 AND instance_id = ?3 AND revoked_at IS NULL",
        )
        .bind(share_id.to_string())
        .bind(tenant_id.as_str())
        .bind(instance_id.into_uuid().to_string())
        .bind(sortable_ts(now))
        .execute(&store.pool)
        .await?;
        Ok(res.rows_affected() == 1)
    }

    async fn create_alert_rule(
        &self,
        rule: &orch8_types::alert::AlertRule,
    ) -> Result<(), StorageError> {
        let store = self;
        let r = rule;

        sqlx::query(
        r"INSERT INTO alert_rules
          (id, tenant_id, name, enabled, condition, destination, cooldown_secs, created_at, updated_at)
          VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
    )
    .bind(r.id.to_string())
    .bind(r.tenant_id.as_str())
    .bind(&r.name)
    .bind(r.enabled)
    .bind(serde_json::to_string(&r.condition)?)
    .bind(serde_json::to_string(&r.destination)?)
    .bind(i64::try_from(r.cooldown_secs).unwrap_or(i64::MAX))
    .bind(sortable_ts(r.created_at))
    .bind(sortable_ts(r.updated_at))
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn get_alert_rule(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        id: uuid::Uuid,
    ) -> Result<Option<orch8_types::alert::AlertRule>, StorageError> {
        use super::alert_rules::row_to_rule;

        let store = self;

        let row = match tenant_id {
            Some(t) => {
                sqlx::query("SELECT * FROM alert_rules WHERE id = ?1 AND tenant_id = ?2")
                    .bind(id.to_string())
                    .bind(t.as_str())
                    .fetch_optional(&store.pool)
                    .await?
            }
            None => {
                sqlx::query("SELECT * FROM alert_rules WHERE id = ?1")
                    .bind(id.to_string())
                    .fetch_optional(&store.pool)
                    .await?
            }
        };
        row.as_ref().map(row_to_rule).transpose()
    }

    async fn list_alert_rules(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::alert::AlertRule>, StorageError> {
        use super::alert_rules::row_to_rule;

        let store = self;

        let cap = i64::from(limit.min(1000));
        let rows =
            match tenant_id {
                Some(t) => sqlx::query(
                    "SELECT * FROM alert_rules WHERE tenant_id = ?1 ORDER BY created_at LIMIT ?2",
                )
                .bind(t.as_str())
                .bind(cap)
                .fetch_all(&store.pool)
                .await?,
                None => {
                    sqlx::query("SELECT * FROM alert_rules ORDER BY created_at LIMIT ?1")
                        .bind(cap)
                        .fetch_all(&store.pool)
                        .await?
                }
            };
        rows.iter().map(row_to_rule).collect()
    }

    async fn list_all_alert_rules(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
    ) -> Result<Vec<orch8_types::alert::AlertRule>, StorageError> {
        use super::alert_rules::row_to_rule;

        let store = self;

        let rows = match tenant_id {
            Some(tenant_id) => {
                sqlx::query("SELECT * FROM alert_rules WHERE tenant_id = ?1 ORDER BY created_at")
                    .bind(tenant_id.as_str())
                    .fetch_all(&store.pool)
                    .await?
            }
            None => {
                sqlx::query("SELECT * FROM alert_rules ORDER BY created_at")
                    .fetch_all(&store.pool)
                    .await?
            }
        };
        rows.iter().map(row_to_rule).collect()
    }

    async fn update_alert_rule(
        &self,
        rule: &orch8_types::alert::AlertRule,
    ) -> Result<bool, StorageError> {
        let store = self;
        let r = rule;

        let res = sqlx::query(
            r"UPDATE alert_rules SET name = ?3, enabled = ?4, condition = ?5, destination = ?6,
              cooldown_secs = ?7, updated_at = ?8
          WHERE id = ?1 AND tenant_id = ?2",
        )
        .bind(r.id.to_string())
        .bind(r.tenant_id.as_str())
        .bind(&r.name)
        .bind(r.enabled)
        .bind(serde_json::to_string(&r.condition)?)
        .bind(serde_json::to_string(&r.destination)?)
        .bind(i64::try_from(r.cooldown_secs).unwrap_or(i64::MAX))
        .bind(sortable_ts(r.updated_at))
        .execute(&store.pool)
        .await?;
        Ok(res.rows_affected() == 1)
    }

    async fn delete_alert_rule(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        id: uuid::Uuid,
    ) -> Result<bool, StorageError> {
        let store = self;

        let mut tx = begin_immediate(&store.pool).await?;
        let res = sqlx::query("DELETE FROM alert_rules WHERE id = ?1 AND tenant_id = ?2")
            .bind(id.to_string())
            .bind(tenant_id.as_str())
            .execute(&mut *tx)
            .await?;
        if res.rows_affected() == 1 {
            sqlx::query("DELETE FROM alert_rule_state WHERE rule_id = ?1")
                .bind(id.to_string())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(res.rows_affected() == 1)
    }

    async fn get_alert_rule_state(
        &self,
        rule_id: uuid::Uuid,
    ) -> Result<Option<orch8_types::alert::AlertRuleState>, StorageError> {
        let store = self;

        let row = sqlx::query("SELECT state, version FROM alert_rule_state WHERE rule_id = ?1")
            .bind(rule_id.to_string())
            .fetch_optional(&store.pool)
            .await?;
        row.map(|r| {
            let mut s: AlertRuleState = serde_json::from_str(&r.try_get::<String, _>("state")?)
                .map_err(StorageError::Serialization)?;
            s.version = r.try_get("version")?;
            Ok(s)
        })
        .transpose()
    }

    async fn cas_alert_rule_state(
        &self,
        state: &orch8_types::alert::AlertRuleState,
        expected_version: i64,
    ) -> Result<bool, StorageError> {
        let store = self;

        let json = serde_json::to_string(state)?;
        let now = sortable_ts(chrono::Utc::now());
        let res = if expected_version == 0 {
            sqlx::query(
                r"INSERT INTO alert_rule_state (rule_id, state, version, updated_at)
              VALUES (?1, ?2, ?3, ?4) ON CONFLICT (rule_id) DO NOTHING",
            )
            .bind(state.rule_id.to_string())
            .bind(json)
            .bind(state.version)
            .bind(now)
            .execute(&store.pool)
            .await?
        } else {
            sqlx::query(
                r"UPDATE alert_rule_state SET state = ?2, version = ?3, updated_at = ?4
              WHERE rule_id = ?1 AND version = ?5",
            )
            .bind(state.rule_id.to_string())
            .bind(json)
            .bind(state.version)
            .bind(now)
            .bind(expected_version)
            .execute(&store.pool)
            .await?
        };
        Ok(res.rows_affected() == 1)
    }

    async fn get_trigger_poll_state(
        &self,
        slug: &str,
    ) -> Result<Option<orch8_types::trigger::TriggerPollState>, StorageError> {
        let store = self;

        let row: Option<PollStateRow> = sqlx::query_as(
            r"SELECT slug, state, last_poll_at, last_error, consecutive_failures, updated_at
          FROM trigger_poll_state WHERE slug = ?1",
        )
        .bind(slug)
        .fetch_optional(&store.pool)
        .await?;
        row.map(PollStateRow::into_state).transpose()
    }

    async fn upsert_trigger_poll_state(
        &self,
        state: &orch8_types::trigger::TriggerPollState,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
        r"INSERT INTO trigger_poll_state (slug, state, last_poll_at, last_error, consecutive_failures, updated_at)
          VALUES (?1,?2,?3,?4,?5,?6)
          ON CONFLICT(slug) DO UPDATE SET
            state=excluded.state, last_poll_at=excluded.last_poll_at,
            last_error=excluded.last_error,
            consecutive_failures=excluded.consecutive_failures,
            updated_at=excluded.updated_at",
    )
    .bind(&state.slug)
    .bind(state.state.to_string())
    .bind(state.last_poll_at.map(|t| t.to_rfc3339()))
    .bind(&state.last_error)
    .bind(state.consecutive_failures)
    .bind(chrono::Utc::now().to_rfc3339())
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn try_acquire_trigger_poll_lease(
        &self,
        slug: &str,
        owner: &str,
        now: chrono::DateTime<chrono::Utc>,
        lease_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let result = sqlx::query(
            r"INSERT INTO trigger_poll_state (slug, lease_owner, lease_until, updated_at)
          VALUES (?1, ?2, ?3, ?4)
          ON CONFLICT(slug) DO UPDATE SET
            lease_owner = excluded.lease_owner,
            lease_until = excluded.lease_until
          WHERE trigger_poll_state.lease_until IS NULL
             OR trigger_poll_state.lease_until < ?4
             OR trigger_poll_state.lease_owner = excluded.lease_owner",
        )
        .bind(slug)
        .bind(owner)
        .bind(lease_until.to_rfc3339())
        .bind(now.to_rfc3339())
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    // === Credentials ===

    async fn create_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError> {
        let store = self;

        let expires = credential.expires_at.map(|t| t.to_rfc3339());
        let created = credential.created_at.to_rfc3339();
        let updated = credential.updated_at.to_rfc3339();
        sqlx::query(
        r"INSERT INTO credentials (id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at)
          VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
    )
    .bind(&credential.id)
    .bind(&credential.tenant_id)
    .bind(&credential.name)
    .bind(credential.kind.to_string())
    .bind(credential.value.expose().to_string())
    .bind(&expires)
    .bind(&credential.refresh_url)
    .bind(credential.refresh_token.as_ref().map(|s| s.expose().to_string()))
    .bind(credential.enabled)
    .bind(&credential.description)
    .bind(&created)
    .bind(&updated)
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn get_credential(
        &self,
        tenant_id: Option<&TenantId>,
        id: &str,
    ) -> Result<Option<orch8_types::credential::CredentialDef>, StorageError> {
        let store = self;

        let row: Option<CredentialRow> = match tenant_id {
        Some(tid) => {
            sqlx::query_as(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials WHERE id = ?1 AND (tenant_id = ?2 OR tenant_id = '')",
            )
            .bind(id)
            .bind(tid.as_str())
            .fetch_optional(&store.pool)
            .await?
        }
        None => {
            sqlx::query_as(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials WHERE id = ?1",
            )
            .bind(id)
            .fetch_optional(&store.pool)
            .await?
        }
    };
        row.map(CredentialRow::into_credential).transpose()
    }

    async fn get_credential_for_claim(
        &self,
        instance_id: InstanceId,
        tenant_id: &TenantId,
        token: DateTime<Utc>,
        id: &str,
    ) -> Result<crate::ClaimedRead<Option<orch8_types::credential::CredentialDef>>, StorageError>
    {
        let store = self;
        let instance = instance_id;
        let tenant = tenant_id;
        let alias = id;

        let mut tx = store.pool.begin().await?;
        let valid:bool=sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS(SELECT 1 FROM task_instances i WHERE i.id=?1 AND i.tenant_id=?2 AND i.state='running' AND i.claimed_at=?3 AND {})",
        super::mobile_execution::ALLOWED.replace("task_instances.","i.")
    ))).bind(instance.to_string()).bind(tenant.as_str()).bind(token.to_rfc3339()).fetch_one(&mut *tx).await?;
        if !valid {
            return Ok(crate::ClaimedRead::Lost);
        }
        let scoped: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM mobile_catalog_run_requests WHERE id=?1)",
        )
        .bind(instance.to_string())
        .fetch_one(&mut *tx)
        .await?;
        let row: Option<CredentialRow> = if scoped {
            sqlx::query_as("SELECT c.* FROM credentials c JOIN mobile_catalog_credential_grants g ON g.credential_id=c.id JOIN mobile_catalog_run_requests r ON r.account_id=g.account_id AND r.catalog_id=g.catalog_id AND r.owner_epoch=g.owner_epoch WHERE r.id=?1 AND g.name=?2 AND c.tenant_id=?3")
            .bind(instance.to_string()).bind(alias).bind(tenant.as_str()).fetch_optional(&mut *tx).await?
        } else {
            sqlx::query_as(
                "SELECT * FROM credentials WHERE id=?1 AND (tenant_id=?2 OR tenant_id='')",
            )
            .bind(alias)
            .bind(tenant.as_str())
            .fetch_optional(&mut *tx)
            .await?
        };
        let credential = row.map(CredentialRow::into_credential).transpose()?;
        tx.commit().await?;
        Ok(crate::ClaimedRead::Value(credential))
    }

    async fn credential_inventory_page(
        &self,
        tenant_id: Option<&TenantId>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::credential::CredentialInventoryEntry>, StorageError> {
        use super::helpers::parse_ts;
        use orch8_types::credential::CredentialInventoryEntry;
        use orch8_types::credential::CredentialKind;
        use orch8_types::error::StorageError;
        use orch8_types::ids::TenantId;
        let store = self;

        let rows: Vec<CredentialInventoryRow> = sqlx::query_as(
        r"SELECT id, tenant_id, name, kind, enabled, expires_at, refresh_url,
                  (refresh_token IS NOT NULL) AS has_refresh_token, description, created_at, updated_at
           FROM credentials WHERE (?1 IS NULL OR tenant_id = ?1 OR tenant_id = '')
                    AND id COLLATE BINARY >= COALESCE(?2, '')
                    AND (?2 IS NULL OR id COLLATE BINARY <> ?2)
                  ORDER BY id COLLATE BINARY LIMIT ?3",
    )
    .bind(tenant_id.map(TenantId::as_str))
    .bind(after)
    .bind(i64::from(limit.min(251)))
    .fetch_all(&store.pool)
    .await?;
        rows.into_iter()
            .map(|row| {
                Ok(CredentialInventoryEntry {
                    id: row.id,
                    tenant_id: row.tenant_id,
                    name: row.name,
                    kind: CredentialKind::from_str_loose(&row.kind).ok_or_else(|| {
                        StorageError::Query(format!("unknown credential kind: {}", row.kind))
                    })?,
                    enabled: row.enabled,
                    expires_at: row.expires_at.as_deref().map(parse_ts).transpose()?,
                    refresh_url: row.refresh_url,
                    has_refresh_token: row.has_refresh_token,
                    description: row.description,
                    created_at: parse_ts(&row.created_at)?,
                    updated_at: parse_ts(&row.updated_at)?,
                })
            })
            .collect()
    }

    async fn list_all_credentials(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        let store = self;

        let rows: Vec<CredentialRow> = match tenant_id {
        Some(tid) => {
            sqlx::query_as(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials WHERE tenant_id = ?1 OR tenant_id = '' ORDER BY id",
            )
            .bind(tid.as_str())
            .fetch_all(&store.pool)
            .await?
        }
        None => {
            sqlx::query_as(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials ORDER BY id",
            )
            .fetch_all(&store.pool)
            .await?
        }
    };
        rows.into_iter()
            .map(CredentialRow::into_credential)
            .collect::<Result<Vec<_>, _>>()
    }

    async fn list_credentials(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        let store = self;

        let cap = limit.min(1000) as i64;
        let rows: Vec<CredentialRow> = match tenant_id {
        Some(tid) => {
            sqlx::query_as(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials WHERE tenant_id = ?1 OR tenant_id = '' ORDER BY id LIMIT ?2",
            )
            .bind(tid.as_str())
            .bind(cap)
            .fetch_all(&store.pool)
            .await?
        }
        None => {
            sqlx::query_as(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials ORDER BY id LIMIT ?1",
            )
            .bind(cap)
            .fetch_all(&store.pool)
            .await?
        }
    };
        rows.into_iter()
            .map(CredentialRow::into_credential)
            .collect::<Result<Vec<_>, _>>()
    }

    async fn update_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError> {
        let store = self;

        let expires = credential.expires_at.map(|t| t.to_rfc3339());
        let now = chrono::Utc::now().to_rfc3339();
        sqlx::query(
            r"UPDATE credentials SET tenant_id=?2, name=?3, kind=?4, value=?5,
          expires_at=?6, refresh_url=?7, refresh_token=?8, enabled=?9, description=?10,
          updated_at=?11, refresh_failures=0, refresh_claimed_until=NULL
          WHERE id=?1",
        )
        .bind(&credential.id)
        .bind(&credential.tenant_id)
        .bind(&credential.name)
        .bind(credential.kind.to_string())
        .bind(credential.value.expose().to_string())
        .bind(&expires)
        .bind(&credential.refresh_url)
        .bind(
            credential
                .refresh_token
                .as_ref()
                .map(|s| s.expose().to_string()),
        )
        .bind(credential.enabled)
        .bind(&credential.description)
        .bind(&now)
        .execute(&store.pool)
        .await?;
        Ok(())
    }

    async fn update_credential_cas(
        &self,
        credential: &orch8_types::credential::CredentialDef,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let expires = credential.expires_at.map(|t| t.to_rfc3339());
        // Strictly advance `updated_at` so the CAS token changes even when two
        // writes land within the clock's resolution.
        let now = chrono::Utc::now().max(expected_updated_at + chrono::Duration::microseconds(1));
        let result = sqlx::query(
            r"UPDATE credentials SET tenant_id=?2, name=?3, kind=?4, value=?5,
          expires_at=?6, refresh_url=?7, refresh_token=?8, enabled=?9, description=?10,
          updated_at=?11, refresh_failures=0, refresh_claimed_until=NULL
          WHERE id=?1 AND updated_at=?12",
        )
        .bind(&credential.id)
        .bind(&credential.tenant_id)
        .bind(&credential.name)
        .bind(credential.kind.to_string())
        .bind(credential.value.expose().to_string())
        .bind(&expires)
        .bind(&credential.refresh_url)
        .bind(
            credential
                .refresh_token
                .as_ref()
                .map(|s| s.expose().to_string()),
        )
        .bind(credential.enabled)
        .bind(&credential.description)
        .bind(now.to_rfc3339())
        .bind(expected_updated_at.to_rfc3339())
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn claim_credential_refresh(
        &self,
        id: &str,
        now: chrono::DateTime<chrono::Utc>,
        lease_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let result = sqlx::query(
            r"UPDATE credentials SET refresh_claimed_until = ?2
          WHERE id = ?1 AND (refresh_claimed_until IS NULL OR refresh_claimed_until < ?3)",
        )
        .bind(id)
        .bind(lease_until.to_rfc3339())
        .bind(now.to_rfc3339())
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn record_credential_refresh_failure(
        &self,
        id: &str,
        now: chrono::DateTime<chrono::Utc>,
        backoff: fn(u32) -> chrono::TimeDelta,
    ) -> Result<u32, StorageError> {
        let store = self;

        let failures: Option<i64> = sqlx::query_scalar(
            r"UPDATE credentials SET refresh_failures = refresh_failures + 1
          WHERE id = ?1 RETURNING refresh_failures",
        )
        .bind(id)
        .fetch_optional(&store.pool)
        .await?;
        let failures = u32::try_from(failures.unwrap_or(0)).unwrap_or(0);
        let retry_at = now.checked_add_signed(backoff(failures)).unwrap_or(now);
        sqlx::query("UPDATE credentials SET refresh_claimed_until = ?2 WHERE id = ?1")
            .bind(id)
            .bind(retry_at.to_rfc3339())
            .execute(&store.pool)
            .await?;
        Ok(failures)
    }

    async fn reset_credential_refresh_failures(&self, id: &str) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
        "UPDATE credentials SET refresh_failures = 0, refresh_claimed_until = NULL WHERE id = ?1",
    )
    .bind(id)
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn delete_credential(&self, id: &str) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("DELETE FROM credentials WHERE id = ?1")
            .bind(id)
            .execute(&store.pool)
            .await?;
        Ok(())
    }

    async fn list_credentials_due_for_refresh(
        &self,
        threshold: std::time::Duration,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        let store = self;

        let cutoff = chrono::Utc::now()
            + chrono::Duration::from_std(threshold).unwrap_or(chrono::Duration::seconds(300));
        let cutoff_str = cutoff.to_rfc3339();
        let rows: Vec<CredentialRow> = sqlx::query_as(
        r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
          FROM credentials
          WHERE kind = 'oauth2' AND enabled = 1
            AND refresh_url IS NOT NULL AND refresh_token IS NOT NULL
            AND expires_at IS NOT NULL AND expires_at <= ?1
            AND (refresh_claimed_until IS NULL OR refresh_claimed_until < ?2)
          ORDER BY refresh_failures, expires_at
          LIMIT ?3",
    )
    .bind(&cutoff_str)
    .bind(chrono::Utc::now().to_rfc3339())
    .bind(i64::from(crate::CREDENTIAL_REFRESH_BATCH))
    .fetch_all(&store.pool)
    .await?;
        // One undecodable row must not stop every other credential's refresh.
        Ok(rows
        .into_iter()
        .filter_map(|row| {
            let id = row.id.clone();
            row.into_credential()
                .map_err(|e| tracing::warn!(credential_id = %id, error = %e, "skipping undecodable credential"))
                .ok()
        })
        .collect())
    }

    // === API keys ===

    async fn create_api_key(
        &self,
        key: &orch8_types::api_key::ApiKeyRecord,
    ) -> Result<(), StorageError> {
        let store = self;

        if key.capabilities.is_empty() {
            return Err(StorageError::Constraint(
                "api key must carry at least one capability".into(),
            ));
        }
        let created = key.created_at.to_rfc3339();
        let last_used = key.last_used_at.map(|t| t.to_rfc3339());
        let expires = key.expires_at.map(|t| t.to_rfc3339());
        sqlx::query(
        r"INSERT INTO api_keys (id, tenant_id, name, capabilities_json, key_hash, created_at, last_used_at, expires_at, revoked)
          VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
    )
    .bind(&key.id)
    .bind(&key.tenant_id)
    .bind(&key.name)
    .bind(serde_json::to_string(&key.capabilities)?)
    .bind(&key.key_hash)
    .bind(&created)
    .bind(&last_used)
    .bind(&expires)
    .bind(key.revoked)
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn lookup_api_key_by_hash(
        &self,
        key_hash: &str,
    ) -> Result<Option<orch8_types::api_key::ApiKeyRecord>, StorageError> {
        let store = self;

        let row: Option<ApiKeyRow> = sqlx::query_as(
        r"SELECT id, tenant_id, name, capabilities_json, key_hash, created_at, last_used_at, expires_at, revoked
          FROM api_keys WHERE key_hash = ?1",
    )
    .bind(key_hash)
    .fetch_optional(&store.pool)
    .await?;
        row.map(ApiKeyRow::into_record).transpose()
    }

    async fn list_api_keys(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::api_key::ApiKeyRecord>, StorageError> {
        let store = self;

        let rows: Vec<ApiKeyRow> = sqlx::query_as(
        r"SELECT id, tenant_id, name, capabilities_json, key_hash, created_at, last_used_at, expires_at, revoked
          FROM api_keys WHERE tenant_id = ?1 ORDER BY created_at DESC LIMIT 1000",
    )
    .bind(tenant_id.as_str())
    .fetch_all(&store.pool)
    .await?;
        rows.into_iter()
            .map(ApiKeyRow::into_record)
            .collect::<Result<Vec<_>, _>>()
    }

    async fn get_api_key_metadata(
        &self,
        tenant_id: &TenantId,
        id: &str,
    ) -> Result<Option<orch8_types::api_key::ApiKeyMetadata>, StorageError> {
        let store = self;

        let row: Option<ApiKeyMetadataRow> = sqlx::query_as(
        "SELECT id, tenant_id, name, capabilities_json, created_at, last_used_at, expires_at, revoked
         FROM api_keys WHERE id = ?1 AND tenant_id = ?2",
    )
    .bind(id)
    .bind(tenant_id.as_str())
    .fetch_optional(&store.pool)
    .await?;
        row.map(ApiKeyMetadataRow::into_metadata).transpose()
    }

    async fn api_key_inventory_page(
        &self,
        tenant_id: &TenantId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::api_key::ApiKeyMetadata>, StorageError> {
        let store = self;

        let rows: Vec<ApiKeyMetadataRow> = sqlx::query_as(
        r"SELECT id, tenant_id, name, capabilities_json, created_at, last_used_at, expires_at, revoked
           FROM api_keys WHERE tenant_id = ?1 AND id COLLATE BINARY >= COALESCE(?2, '')
            AND (?2 IS NULL OR id COLLATE BINARY <> ?2)
          ORDER BY id COLLATE BINARY LIMIT ?3",
    )
    .bind(tenant_id.as_str())
    .bind(after)
    .bind(i64::from(limit))
    .fetch_all(&store.pool)
    .await?;
        rows.into_iter()
            .map(ApiKeyMetadataRow::into_metadata)
            .collect()
    }

    async fn revoke_tenant_api_key(
        &self,
        tenant_id: &TenantId,
        id: &str,
    ) -> Result<bool, StorageError> {
        use super::api_keys::revoke_matching;

        let store = self;

        revoke_matching(store, id, Some(tenant_id)).await
    }

    async fn revoke_api_key(&self, id: &str) -> Result<bool, StorageError> {
        use super::api_keys::revoke_matching;

        let store = self;

        revoke_matching(store, id, None).await
    }

    async fn touch_api_key(
        &self,
        id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("UPDATE api_keys SET last_used_at = ?1 WHERE id = ?2")
            .bind(at.to_rfc3339())
            .bind(id)
            .execute(&store.pool)
            .await?;
        Ok(())
    }

    // === Cluster ===

    async fn register_node(
        &self,
        node: &orch8_types::cluster::ClusterNode,
    ) -> Result<(), StorageError> {
        use super::helpers::ts;
        let storage = self;

        sqlx::query("INSERT OR REPLACE INTO cluster_nodes (id,name,status,registered_at,last_heartbeat_at,drain,drain_started_at,stopped_at,capabilities_withdrawn,execution_handoff_evidence) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)")
        .bind(node.id.to_string())
        .bind(&node.name)
        .bind(node.status.to_string())
        .bind(ts(node.registered_at))
        .bind(ts(node.last_heartbeat_at))
        .bind(node.drain as i32)
        .bind(node.drain_started_at.map(ts))
        .bind(node.stopped_at.map(ts))
        .bind(node.capabilities_withdrawn as i32)
        .bind(&node.execution_handoff_evidence)
        .execute(&storage.pool).await?;
        Ok(())
    }

    async fn heartbeat_node(&self, node_id: Uuid) -> Result<(), StorageError> {
        let storage = self;

        // L2-16: see the Postgres backend — revive a reaped (not deregistered)
        // node when it heartbeats again.
        sqlx::query(
            "UPDATE cluster_nodes SET last_heartbeat_at=?2,
             status = CASE WHEN status='stopped' AND execution_handoff_evidence IS NULL
                           THEN 'active' ELSE status END,
             stopped_at = CASE WHEN status='stopped' AND execution_handoff_evidence IS NULL
                               THEN NULL ELSE stopped_at END
         WHERE id=?1",
        )
        .bind(node_id.to_string())
        .bind(ts(Utc::now()))
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn record_wasm_revision_ready(
        &self,
        node: Uuid,
        revision: orch8_types::ids::SequenceId,
        ready_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
        "INSERT INTO wasm_revision_readiness(node_id, sequence_id, ready_until) VALUES (?1,?2,?3)
         ON CONFLICT(sequence_id,node_id) DO UPDATE SET ready_until=excluded.ready_until",
    )
    .bind(node.to_string())
    .bind(revision.to_string())
    .bind(ts(ready_until))
    .execute(&storage.pool)
    .await?;
        Ok(())
    }

    async fn list_wasm_ready_nodes(
        &self,
        revision: orch8_types::ids::SequenceId,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<Uuid>, StorageError> {
        let storage = self;

        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT r.node_id FROM wasm_revision_readiness r JOIN cluster_nodes n ON n.id=r.node_id
         WHERE r.sequence_id=?1 AND julianday(r.ready_until)>julianday(?2)
         AND n.status='active' AND n.drain=0 AND n.capabilities_withdrawn=0 ORDER BY r.node_id",
        )
        .bind(revision.to_string())
        .bind(ts(now))
        .fetch_all(&storage.pool)
        .await?;
        ids.iter()
            .map(|id| Uuid::parse_str(id).map_err(|error| StorageError::Query(error.to_string())))
            .collect()
    }

    async fn list_wasm_executor_readiness(
        &self,
        revision: orch8_types::ids::SequenceId,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<crate::WasmExecutorReadiness>, StorageError> {
        let store = self;

        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT n.id, n.name, CASE
            WHEN n.status='stopped' THEN 'stopped'
            WHEN n.status='draining' OR n.drain=1 THEN 'draining'
            WHEN n.capabilities_withdrawn=1 THEN 'capabilities_withdrawn'
            WHEN n.status<>'active' THEN 'unavailable'
            WHEN r.ready_until IS NULL THEN 'awaiting_candidate'
            WHEN julianday(r.ready_until)>julianday(?2) THEN 'ready'
            ELSE 'expired'
         END
         FROM cluster_nodes n LEFT JOIN wasm_revision_readiness r
           ON r.node_id=n.id AND r.sequence_id=?1
         ORDER BY n.id",
        )
        .bind(revision.to_string())
        .bind(ts(now))
        .fetch_all(&store.pool)
        .await?;
        rows.into_iter()
            .map(|(id, name, status)| {
                Ok(crate::WasmExecutorReadiness {
                    id: Uuid::parse_str(&id)
                        .map_err(|error| StorageError::Query(error.to_string()))?,
                    name,
                    status,
                })
            })
            .collect()
    }

    async fn drain_node(&self, node_id: Uuid) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("UPDATE cluster_nodes SET drain=1, status='draining', drain_started_at=COALESCE(drain_started_at, ?2), capabilities_withdrawn=1 WHERE id=?1")
        .bind(node_id.to_string())
        .bind(ts(Utc::now()))
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn deregister_node(&self, node_id: Uuid) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("UPDATE cluster_nodes SET status='stopped', stopped_at=?2, capabilities_withdrawn=1, execution_handoff_evidence='scheduler_drained; in_flight_work_completed_or_durably_recoverable' WHERE id=?1")
        .bind(node_id.to_string())
        .bind(ts(Utc::now()))
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn list_nodes(&self) -> Result<Vec<orch8_types::cluster::ClusterNode>, StorageError> {
        use super::helpers::row_to_cluster_node;
        let storage = self;

        let rows = sqlx::query("SELECT * FROM cluster_nodes ORDER BY registered_at")
            .fetch_all(&storage.pool)
            .await?;
        rows.iter().map(row_to_cluster_node).collect()
    }

    async fn should_drain(&self, node_id: Uuid) -> Result<bool, StorageError> {
        let storage = self;

        let row = sqlx::query("SELECT drain FROM cluster_nodes WHERE id=?1")
            .bind(node_id.to_string())
            .fetch_optional(&storage.pool)
            .await?;
        Ok(row.is_some_and(|r| r.get::<i32, _>("drain") != 0))
    }

    async fn reap_stale_nodes(
        &self,
        stale_threshold: std::time::Duration,
    ) -> Result<u64, StorageError> {
        let storage = self;

        // Mirror the Postgres backend: flip any `active` node whose last
        // heartbeat is older than the cutoff to `stopped`. Previously a no-op
        // stub — which left dead nodes listed as active forever in SQLite
        // mode, and masked cluster-drain behavior in local dev.
        let cutoff = Utc::now()
            - chrono::Duration::from_std(stale_threshold)
                .unwrap_or_else(|_| chrono::Duration::seconds(300));
        let result = sqlx::query(
            "UPDATE cluster_nodes SET status='stopped', stopped_at=?2
         WHERE status='active' AND last_heartbeat_at < ?1",
        )
        .bind(ts(cutoff))
        .bind(ts(Utc::now()))
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected())
    }

    // === Circuit Breakers ===

    async fn upsert_circuit_breaker(
        &self,
        state: &orch8_types::circuit_breaker::CircuitBreakerState,
    ) -> Result<(), StorageError> {
        let storage = self;

        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        let result = async {
            let generation =
                super::breaker_order::reserve_on(&mut tx, &state.tenant_id, &state.handler).await?;

            let opened_at: Option<String> = state.opened_at.map(ts);
            sqlx::query(
                "INSERT INTO circuit_breakers \
            (tenant_id,handler,state,failure_count,failure_threshold,cooldown_secs,opened_at) \
         VALUES (?1,?2,?3,?4,?5,?6,?7) \
         ON CONFLICT(tenant_id,handler) DO UPDATE SET \
            state=excluded.state, \
            failure_count=excluded.failure_count, \
            failure_threshold=excluded.failure_threshold, \
            cooldown_secs=excluded.cooldown_secs, \
            opened_at=excluded.opened_at",
            )
            .bind(state.tenant_id.as_str())
            .bind(&state.handler)
            .bind(state.state.to_string())
            .bind(state.failure_count as i64)
            .bind(state.failure_threshold as i64)
            .bind(state.cooldown_secs as i64)
            .bind(opened_at)
            .execute(&mut *tx)
            .await?;
            super::breaker_order::mark_on(&mut tx, &state.tenant_id, &state.handler, generation)
                .await?;
            Ok(())
        }
        .await;
        super::finish_transaction(tx, result).await
    }

    async fn list_open_circuit_breakers(
        &self,
    ) -> Result<Vec<orch8_types::circuit_breaker::CircuitBreakerState>, StorageError> {
        let storage = self;

        let rows = sqlx::query(
        "SELECT tenant_id,handler,state,failure_count,failure_threshold,cooldown_secs,opened_at \
         FROM circuit_breakers WHERE state = 'open'",
    )
    .fetch_all(&storage.pool)
    .await?;

        rows.iter()
            .map(|row| -> Result<CircuitBreakerState, StorageError> {
                let state_str: String = row.get("state");
                let state = match state_str.as_str() {
                    "open" => BreakerState::Open,
                    "half_open" => BreakerState::HalfOpen,
                    "closed" => BreakerState::Closed,
                    other => {
                        return Err(StorageError::Query(format!(
                            "unknown breaker state '{other}'"
                        )));
                    }
                };
                let opened_at: Option<DateTime<Utc>> =
                    parse_ts_opt(row.get::<Option<String>, _>("opened_at"))?;
                Ok(CircuitBreakerState {
                    tenant_id: TenantId::unchecked(row.get::<String, _>("tenant_id")),
                    handler: row.get::<String, _>("handler"),
                    state,
                    failure_count: row.get::<i64, _>("failure_count") as u32,
                    failure_threshold: row.get::<i64, _>("failure_threshold") as u32,
                    cooldown_secs: row.get::<i64, _>("cooldown_secs") as u64,
                    opened_at,
                })
            })
            .collect()
    }

    async fn delete_circuit_breaker(
        &self,
        tenant_id: &TenantId,
        handler: &str,
    ) -> Result<(), StorageError> {
        let storage = self;

        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        let result = async {
            let generation = super::breaker_order::reserve_on(&mut tx, tenant_id, handler).await?;

            sqlx::query("DELETE FROM circuit_breakers WHERE tenant_id=?1 AND handler=?2")
                .bind(tenant_id.as_str())
                .bind(handler)
                .execute(&mut *tx)
                .await?;
            super::breaker_order::mark_on(&mut tx, tenant_id, handler, generation).await?;
            Ok(())
        }
        .await;
        super::finish_transaction(tx, result).await
    }

    // === Audit Log ===

    async fn append_audit_log(
        &self,
        entry: &orch8_types::audit::AuditLogEntry,
    ) -> Result<(), StorageError> {
        use super::audit::append_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        append_on(&mut conn, entry).await
    }

    async fn get_bounded_workbench_events(
        &self,
        instance: InstanceId,
        tenant: &TenantId,
        after: Option<crate::workbench::EventKey>,
        limit: u32,
    ) -> Result<Option<Vec<crate::workbench::EventRow>>, StorageError> {
        let rows = sqlx::query_as::<_, crate::workbench::EventRecord>(
            crate::workbench::SQLITE_EVENT_PAGE_QUERY,
        )
        .bind(instance.to_string())
        .bind(after.map(|key| helpers::ts(key.timestamp)))
        .bind(after.map(|key| key.rank))
        .bind(after.map(|key| key.id.to_string()))
        .bind(i64::from(limit))
        .bind(tenant.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(crate::workbench::EventRecord::into_event)
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    async fn list_audit_log(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<orch8_types::audit::AuditLogEntry>, StorageError> {
        let storage = self;

        let rows = sqlx::query(
            "SELECT * FROM audit_log WHERE instance_id=?1 ORDER BY created_at DESC LIMIT ?2",
        )
        .bind(instance_id.into_uuid().to_string())
        .bind(limit as i64)
        .fetch_all(&storage.pool)
        .await?;
        rows.iter().map(row_to_audit).collect()
    }

    async fn list_audit_log_by_tenant(
        &self,
        tenant_id: &TenantId,
        limit: u32,
    ) -> Result<Vec<orch8_types::audit::AuditLogEntry>, StorageError> {
        let storage = self;

        let rows = sqlx::query(
            "SELECT * FROM audit_log WHERE tenant_id=?1 ORDER BY created_at DESC LIMIT ?2",
        )
        .bind(tenant_id.as_str())
        .bind(limit as i64)
        .fetch_all(&storage.pool)
        .await?;
        rows.iter().map(row_to_audit).collect()
    }

    async fn list_tenant_changes(
        &self,
        tenant_id: &TenantId,
        after: Option<orch8_types::audit::ChangeCursor>,
        limit: u32,
    ) -> Result<Vec<orch8_types::audit::AuditLogEntry>, StorageError> {
        let storage = self;

        let rows = if let Some(cursor) = after {
            sqlx::query(
            "SELECT * FROM audit_log WHERE tenant_id=?1 AND (created_at>?2 OR (created_at=?2 AND id>?3)) ORDER BY created_at ASC, id ASC LIMIT ?4",
        )
        .bind(tenant_id.as_str())
        .bind(ts(cursor.created_at))
        .bind(cursor.id.to_string())
        .bind(i64::from(limit))
        .fetch_all(&storage.pool)
        .await?
        } else {
            sqlx::query(
            "SELECT * FROM audit_log WHERE tenant_id=?1 ORDER BY created_at ASC, id ASC LIMIT ?2",
        )
        .bind(tenant_id.as_str())
        .bind(i64::from(limit))
        .fetch_all(&storage.pool)
        .await?
        };
        rows.iter().map(row_to_audit).collect()
    }

    // === Rollback policies ===

    async fn create_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        error_rate_threshold: f64,
        time_window_secs: i32,
        cooldown_secs: Option<i32>,
        confirmation_window_secs: Option<i32>,
        webhook_url: Option<&str>,
    ) -> Result<(), StorageError> {
        self.save_rollback_policy(
            tenant_id,
            sequence_name,
            crate::RollbackPolicyUpdate {
                error_rate_threshold,
                time_window_secs,
                cooldown_secs,
                confirmation_window_secs,
                webhook_url,
                min_samples: None,
            },
        )
        .await
        .map(|_| ())
    }

    async fn save_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        update: crate::RollbackPolicyUpdate<'_>,
    ) -> Result<orch8_types::rollback::RollbackPolicy, StorageError> {
        use super::rollback::read_rollback_policy;

        let storage = self;

        let mut tx = storage.pool.begin().await?;
        sqlx::query(
            "INSERT INTO rollback_policies (
             tenant_id, sequence_name, error_rate_threshold, time_window_secs,
             cooldown_secs, confirmation_window_secs, webhook_url, min_samples
         )
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, COALESCE(?8, ?9))
         ON CONFLICT (tenant_id, sequence_name) DO UPDATE SET
           error_rate_threshold = excluded.error_rate_threshold,
           time_window_secs = excluded.time_window_secs,
           cooldown_secs = excluded.cooldown_secs,
           confirmation_window_secs = excluded.confirmation_window_secs,
           webhook_url = excluded.webhook_url,
           min_samples = COALESCE(?8, rollback_policies.min_samples),
           enabled = 1,
           updated_at = datetime('now')",
        )
        .bind(tenant_id)
        .bind(sequence_name)
        .bind(update.error_rate_threshold)
        .bind(update.time_window_secs)
        .bind(update.cooldown_secs.unwrap_or(3600))
        .bind(update.confirmation_window_secs.unwrap_or(60))
        .bind(update.webhook_url)
        .bind(update.min_samples)
        .bind(DEFAULT_MIN_SAMPLES)
        .execute(&mut *tx)
        .await?;

        let policy = read_rollback_policy(&mut *tx, tenant_id, sequence_name)
            .await?
            .ok_or_else(|| StorageError::Query("rollback policy missing after save".into()))?;
        tx.commit().await?;
        Ok(policy)
    }

    async fn get_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
    ) -> Result<Option<orch8_types::rollback::RollbackPolicy>, StorageError> {
        use super::rollback::read_rollback_policy;

        let storage = self;

        read_rollback_policy(&storage.pool, tenant_id, sequence_name).await
    }

    async fn list_rollback_policies(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::rollback::RollbackPolicy>, StorageError> {
        let storage = self;

        let rows: Vec<(
            i64,
            String,
            String,
            f64,
            i32,
            i32,
            i32,
            i32,
            Option<String>,
            i32,
            String,
            String,
        )> = if let Some(t) = tenant_id {
            sqlx::query_as(
            "SELECT id, tenant_id, sequence_name, error_rate_threshold, time_window_secs, enabled, cooldown_secs, confirmation_window_secs, webhook_url, min_samples, created_at, updated_at
             FROM rollback_policies WHERE tenant_id = ? ORDER BY tenant_id, sequence_name LIMIT ?"
        )
        .bind(t)
        .bind(limit)
        .fetch_all(&storage.pool)
        .await?
        } else {
            sqlx::query_as(
            "SELECT id, tenant_id, sequence_name, error_rate_threshold, time_window_secs, enabled, cooldown_secs, confirmation_window_secs, webhook_url, min_samples, created_at, updated_at
             FROM rollback_policies ORDER BY tenant_id, sequence_name LIMIT ?"
        )
        .bind(limit)
        .fetch_all(&storage.pool)
        .await?
        };
        rows.into_iter()
            .map(
                |(
                    id,
                    tenant_id,
                    sequence_name,
                    error_rate_threshold,
                    time_window_secs,
                    enabled,
                    cooldown_secs,
                    confirmation_window_secs,
                    webhook_url,
                    min_samples,
                    created_at,
                    updated_at,
                )|
                 -> Result<orch8_types::rollback::RollbackPolicy, StorageError> {
                    Ok(orch8_types::rollback::RollbackPolicy {
                        id,
                        tenant_id,
                        sequence_name,
                        error_rate_threshold,
                        time_window_secs,
                        enabled: enabled != 0,
                        cooldown_secs,
                        confirmation_window_secs,
                        webhook_url,
                        min_samples,
                        created_at: parse_ts(&created_at)?,
                        updated_at: parse_ts(&updated_at)?,
                    })
                },
            )
            .collect()
    }

    async fn delete_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("DELETE FROM rollback_policies WHERE tenant_id = ? AND sequence_name = ?")
            .bind(tenant_id)
            .bind(sequence_name)
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn record_rollback(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        error_rate: f64,
        threshold: f64,
        reason: &str,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
            "INSERT INTO rollback_history (tenant_id, sequence_name, error_rate, threshold, reason)
         VALUES (?, ?, ?, ?, ?)",
        )
        .bind(tenant_id)
        .bind(sequence_name)
        .bind(error_rate)
        .bind(threshold)
        .bind(reason)
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn query_error_stats(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        window_secs: i64,
    ) -> Result<(i64, i64), StorageError> {
        let storage = self;

        let start = chrono::Utc::now() - chrono::Duration::seconds(window_secs);
        let start_str = start.to_rfc3339();
        let row: (i64, i64) = sqlx::query_as(
            r"SELECT
           COUNT(*) FILTER (WHERE event_type = 'InstanceFailed') as failed,
           COUNT(*) as total
         FROM telemetry_events
         WHERE COALESCE(received_at, created_at) >= ?1
           AND json_extract(payload, '$.sequence_name') = ?2
           AND json_extract(payload, '$.tenant_id') = ?3",
        )
        .bind(start_str)
        .bind(sequence_name)
        .bind(tenant_id)
        .fetch_one(&storage.pool)
        .await?;
        Ok(row)
    }

    async fn set_rollback_min_samples(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        min_samples: i32,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
        "UPDATE rollback_policies SET min_samples = ?3, updated_at = datetime('now') WHERE tenant_id = ?1 AND sequence_name = ?2",
    )
    .bind(tenant_id)
    .bind(sequence_name)
    .bind(min_samples)
    .execute(&storage.pool)
    .await?;
        Ok(())
    }

    async fn query_error_rate(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        window_secs: i64,
    ) -> Result<Option<f64>, StorageError> {
        let (failed, total) = self
            .query_error_stats(tenant_id, sequence_name, window_secs)
            .await?;
        Ok(if total > 0 {
            #[allow(clippy::cast_precision_loss)]
            Some(failed as f64 / total as f64)
        } else {
            None
        })
    }

    async fn list_rollback_history(
        &self,
        tenant_id: Option<&str>,
        sequence_name: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::rollback::RollbackHistory>, StorageError> {
        let storage = self;

        let mut query = String::from(
            "SELECT id, tenant_id, sequence_name, triggered_at, error_rate, threshold, previous_manifest_version, reason, alert_sent FROM rollback_history WHERE 1=1",
        );
        if tenant_id.is_some() {
            query.push_str(" AND tenant_id = ?");
        }
        if sequence_name.is_some() {
            query.push_str(" AND sequence_name = ?");
        }
        query.push_str(" ORDER BY triggered_at DESC, id DESC LIMIT ?");

        let mut q = sqlx::query_as(AssertSqlSafe(query.as_str()));
        if let Some(t) = tenant_id {
            q = q.bind(t);
        }
        if let Some(s) = sequence_name {
            q = q.bind(s);
        }
        q = q.bind(limit);

        let rows: Vec<(
            i64,
            String,
            String,
            String,
            f64,
            f64,
            Option<String>,
            String,
            i32,
        )> = q.fetch_all(&storage.pool).await?;

        rows.into_iter()
            .map(
                |(
                    id,
                    tenant_id,
                    sequence_name,
                    triggered_at,
                    error_rate,
                    threshold,
                    previous_manifest_version,
                    reason,
                    alert_sent,
                )|
                 -> Result<orch8_types::rollback::RollbackHistory, StorageError> {
                    Ok(orch8_types::rollback::RollbackHistory {
                        id,
                        tenant_id,
                        sequence_name,
                        triggered_at: parse_ts(&triggered_at)?,
                        error_rate,
                        threshold,
                        previous_manifest_version,
                        reason,
                        alert_sent: alert_sent != 0,
                    })
                },
            )
            .collect()
    }

    // === Health ===

    async fn ping(&self) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("SELECT 1")
            .execute(&storage.pool)
            .await
            .map_err(|e| StorageError::Connection(e.to_string()))?;
        Ok(())
    }
}

#[derive(sqlx::FromRow)]
struct PluginRow {
    name: String,
    plugin_type: String,
    source: String,
    tenant_id: String,
    enabled: bool,
    config: String,
    description: Option<String>,
    created_at: String,
    updated_at: String,
}

impl PluginRow {
    fn into_plugin(self) -> Result<PluginDef, StorageError> {
        Ok(PluginDef {
            name: self.name,
            plugin_type: PluginType::from_str_loose(&self.plugin_type).ok_or_else(|| {
                StorageError::Query(format!("unknown plugin type: {}", self.plugin_type))
            })?,
            source: self.source,
            tenant_id: self.tenant_id,
            enabled: self.enabled,
            config: serde_json::from_str(&self.config).map_err(StorageError::Serialization)?,
            description: self.description,
            created_at: parse_ts(&self.created_at)?,
            updated_at: parse_ts(&self.updated_at)?,
        })
    }
}

#[derive(sqlx::FromRow)]
struct TriggerRow {
    slug: String,
    sequence_name: String,
    version: Option<i32>,
    tenant_id: String,
    namespace: String,
    enabled: bool,
    secret: Option<String>,
    trigger_type: String,
    config: String,
    created_at: String,
    updated_at: String,
}

impl TriggerRow {
    fn into_trigger(self) -> Result<TriggerDef, StorageError> {
        Ok(TriggerDef {
            slug: self.slug,
            sequence_name: self.sequence_name,
            version: self.version,
            tenant_id: TenantId::unchecked(self.tenant_id),
            namespace: self.namespace,
            enabled: self.enabled,
            secret: self.secret.map(orch8_types::config::SecretString::new),
            trigger_type: TriggerType::from_str_loose(&self.trigger_type).ok_or_else(|| {
                StorageError::Query(format!("unknown trigger type: {}", self.trigger_type))
            })?,
            config: serde_json::from_str(&self.config).map_err(StorageError::Serialization)?,
            created_at: parse_ts(&self.created_at)?,
            updated_at: parse_ts(&self.updated_at)?,
        })
    }
}

#[derive(sqlx::FromRow)]
struct PollStateRow {
    slug: String,
    state: String,
    last_poll_at: Option<String>,
    last_error: Option<String>,
    consecutive_failures: i32,
    updated_at: String,
}

impl PollStateRow {
    fn into_state(self) -> Result<TriggerPollState, StorageError> {
        Ok(TriggerPollState {
            slug: self.slug,
            state: serde_json::from_str(&self.state).map_err(StorageError::Serialization)?,
            last_poll_at: parse_ts_opt(self.last_poll_at)?,
            last_error: self.last_error,
            consecutive_failures: self.consecutive_failures,
            updated_at: parse_ts(&self.updated_at)?,
        })
    }
}

#[derive(sqlx::FromRow)]
struct CredentialRow {
    id: String,
    tenant_id: String,
    name: String,
    kind: String,
    value: String,
    expires_at: Option<String>,
    refresh_url: Option<String>,
    refresh_token: Option<String>,
    enabled: bool,
    description: Option<String>,
    created_at: String,
    updated_at: String,
}

impl CredentialRow {
    fn into_credential(self) -> Result<CredentialDef, StorageError> {
        Ok(CredentialDef {
            id: self.id,
            tenant_id: self.tenant_id,
            name: self.name,
            kind: CredentialKind::from_str_loose(&self.kind).ok_or_else(|| {
                StorageError::Query(format!("unknown credential kind: {}", self.kind))
            })?,
            value: orch8_types::config::SecretString::new(self.value),
            expires_at: self.expires_at.as_deref().map(parse_ts).transpose()?,
            refresh_url: self.refresh_url,
            refresh_token: self
                .refresh_token
                .map(orch8_types::config::SecretString::new),
            enabled: self.enabled,
            description: self.description,
            created_at: parse_ts(&self.created_at)?,
            updated_at: parse_ts(&self.updated_at)?,
        })
    }
}

#[derive(sqlx::FromRow)]
struct CredentialInventoryRow {
    id: String,
    tenant_id: String,
    name: String,
    kind: String,
    enabled: bool,
    expires_at: Option<String>,
    refresh_url: Option<String>,
    has_refresh_token: bool,
    description: Option<String>,
    created_at: String,
    updated_at: String,
}

#[derive(sqlx::FromRow)]
struct ApiKeyRow {
    #[sqlx(flatten)]
    metadata: ApiKeyMetadataRow,
    key_hash: String,
}

impl ApiKeyRow {
    fn into_record(self) -> Result<ApiKeyRecord, StorageError> {
        let metadata = self.metadata.into_metadata()?;
        Ok(ApiKeyRecord {
            id: metadata.id,
            tenant_id: metadata.tenant_id,
            name: metadata.name,
            capabilities: metadata.capabilities,
            key_hash: self.key_hash,
            created_at: metadata.created_at,
            last_used_at: metadata.last_used_at,
            expires_at: metadata.expires_at,
            revoked: metadata.revoked,
        })
    }
}

#[derive(sqlx::FromRow)]
struct ApiKeyMetadataRow {
    id: String,
    tenant_id: String,
    name: String,
    capabilities_json: String,
    created_at: String,
    last_used_at: Option<String>,
    expires_at: Option<String>,
    revoked: bool,
}

impl ApiKeyMetadataRow {
    fn into_metadata(self) -> Result<ApiKeyMetadata, StorageError> {
        Ok(ApiKeyMetadata {
            id: self.id,
            tenant_id: self.tenant_id,
            name: self.name,
            // An empty stored list grants no capabilities.
            capabilities: serde_json::from_str(&self.capabilities_json)?,
            created_at: parse_ts(&self.created_at)?,
            last_used_at: self.last_used_at.as_deref().map(parse_ts).transpose()?,
            expires_at: self.expires_at.as_deref().map(parse_ts).transpose()?,
            revoked: self.revoked,
        })
    }
}
