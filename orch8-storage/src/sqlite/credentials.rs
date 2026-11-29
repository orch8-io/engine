use orch8_types::credential::{CredentialDef, CredentialInventoryEntry, CredentialKind};
use orch8_types::error::StorageError;
use orch8_types::ids::TenantId;

use super::SqliteStorage;
use super::helpers::parse_ts;

pub(super) async fn create(
    store: &SqliteStorage,
    credential: &CredentialDef,
) -> Result<(), StorageError> {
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

pub(super) async fn get(
    store: &SqliteStorage,
    tenant_id: Option<&TenantId>,
    id: &str,
) -> Result<Option<CredentialDef>, StorageError> {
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

pub(super) async fn list_all(
    store: &SqliteStorage,
    tenant_id: Option<&TenantId>,
) -> Result<Vec<CredentialDef>, StorageError> {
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

pub(super) async fn list(
    store: &SqliteStorage,
    tenant_id: Option<&TenantId>,
    limit: u32,
) -> Result<Vec<CredentialDef>, StorageError> {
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

pub(super) async fn inventory_page(
    store: &SqliteStorage,
    tenant_id: Option<&TenantId>,
    after: Option<&str>,
    limit: u32,
) -> Result<Vec<CredentialInventoryEntry>, StorageError> {
    let rows: Vec<CredentialInventoryRow> = sqlx::query_as(
        r#"SELECT id, tenant_id, name, kind, enabled, expires_at, refresh_url,
                  (refresh_token IS NOT NULL) AS has_refresh_token, description, created_at, updated_at
           FROM credentials WHERE (?1 IS NULL OR tenant_id = ?1 OR tenant_id = '')
                    AND id COLLATE BINARY >= COALESCE(?2, '')
                    AND (?2 IS NULL OR id COLLATE BINARY <> ?2)
                  ORDER BY id COLLATE BINARY LIMIT ?3"#,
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

pub(super) async fn update(
    store: &SqliteStorage,
    credential: &CredentialDef,
) -> Result<(), StorageError> {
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

pub(super) async fn update_cas(
    store: &SqliteStorage,
    credential: &CredentialDef,
    expected_updated_at: chrono::DateTime<chrono::Utc>,
) -> Result<bool, StorageError> {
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

pub(super) async fn claim_refresh(
    store: &SqliteStorage,
    id: &str,
    now: chrono::DateTime<chrono::Utc>,
    lease_until: chrono::DateTime<chrono::Utc>,
) -> Result<bool, StorageError> {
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

pub(super) async fn record_refresh_failure(
    store: &SqliteStorage,
    id: &str,
    now: chrono::DateTime<chrono::Utc>,
    backoff: fn(u32) -> chrono::TimeDelta,
) -> Result<u32, StorageError> {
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

pub(super) async fn reset_refresh_failures(
    store: &SqliteStorage,
    id: &str,
) -> Result<(), StorageError> {
    sqlx::query(
        "UPDATE credentials SET refresh_failures = 0, refresh_claimed_until = NULL WHERE id = ?1",
    )
    .bind(id)
    .execute(&store.pool)
    .await?;
    Ok(())
}

pub(super) async fn delete(store: &SqliteStorage, id: &str) -> Result<(), StorageError> {
    sqlx::query("DELETE FROM credentials WHERE id = ?1")
        .bind(id)
        .execute(&store.pool)
        .await?;
    Ok(())
}

pub(super) async fn list_due_for_refresh(
    store: &SqliteStorage,
    threshold: std::time::Duration,
) -> Result<Vec<CredentialDef>, StorageError> {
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

/// One snapshot binds both the scheduler claim and any catalog credential grant.
pub(super) async fn get_for_claim(
    store: &SqliteStorage,
    instance: orch8_types::ids::InstanceId,
    tenant: &TenantId,
    token: chrono::DateTime<chrono::Utc>,
    alias: &str,
) -> Result<crate::ClaimedRead<Option<CredentialDef>>, StorageError> {
    let mut tx = store.pool.begin().await?;
    let valid:bool=sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS(SELECT 1 FROM task_instances i WHERE i.id=?1 AND i.tenant_id=?2 AND i.state='running' AND i.claimed_at=?3 AND {})",
        super::mobile_execution::ALLOWED.replace("task_instances.","i.")
    ))).bind(instance.to_string()).bind(tenant.as_str()).bind(token.to_rfc3339()).fetch_one(&mut *tx).await?;
    if !valid {
        return Ok(crate::ClaimedRead::Lost);
    }
    let scoped: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM mobile_catalog_run_requests WHERE id=?1)")
            .bind(instance.to_string())
            .fetch_one(&mut *tx)
            .await?;
    let row: Option<CredentialRow> = if scoped {
        sqlx::query_as("SELECT c.* FROM credentials c JOIN mobile_catalog_credential_grants g ON g.credential_id=c.id JOIN mobile_catalog_run_requests r ON r.account_id=g.account_id AND r.catalog_id=g.catalog_id AND r.owner_epoch=g.owner_epoch WHERE r.id=?1 AND g.name=?2 AND c.tenant_id=?3")
            .bind(instance.to_string()).bind(alias).bind(tenant.as_str()).fetch_optional(&mut *tx).await?
    } else {
        sqlx::query_as("SELECT * FROM credentials WHERE id=?1 AND (tenant_id=?2 OR tenant_id='')")
            .bind(alias)
            .bind(tenant.as_str())
            .fetch_optional(&mut *tx)
            .await?
    };
    let credential = row.map(CredentialRow::into_credential).transpose()?;
    tx.commit().await?;
    Ok(crate::ClaimedRead::Value(credential))
}
