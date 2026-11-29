use orch8_types::credential::{CredentialDef, CredentialInventoryEntry, CredentialKind};
use orch8_types::error::StorageError;
use orch8_types::ids::TenantId;

use super::PostgresStorage;

pub(super) async fn create(
    store: &PostgresStorage,
    credential: &CredentialDef,
) -> Result<(), StorageError> {
    sqlx::query(
        r"INSERT INTO credentials (id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
    )
    .bind(&credential.id)
    .bind(&credential.tenant_id)
    .bind(&credential.name)
    .bind(credential.kind.to_string())
    .bind(credential.value.expose().to_string())
    .bind(credential.expires_at)
    .bind(&credential.refresh_url)
    .bind(credential.refresh_token.as_ref().map(|s| s.expose().to_string()))
    .bind(credential.enabled)
    .bind(&credential.description)
    .bind(credential.created_at)
    .bind(credential.updated_at)
    .execute(&store.pool)
    .await?;
    Ok(())
}

pub(super) async fn get(
    store: &PostgresStorage,
    tenant_id: Option<&TenantId>,
    id: &str,
) -> Result<Option<CredentialDef>, StorageError> {
    // `tenant_id = ''` is the shared/global-credential sentinel (see
    // `create`'s column default and `list`'s equivalent OR clause).
    // `tenant_id: None` is an intentionally unscoped lookup for trusted
    // system contexts not acting on behalf of one tenant.
    let row = match tenant_id {
        Some(tid) => {
            sqlx::query_as::<_, CredentialRow>(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials WHERE id = $1 AND (tenant_id = $2 OR tenant_id = '')",
            )
            .bind(id)
            .bind(tid.as_str())
            .fetch_optional(&store.pool)
            .await?
        }
        None => {
            sqlx::query_as::<_, CredentialRow>(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials WHERE id = $1",
            )
            .bind(id)
            .fetch_optional(&store.pool)
            .await?
        }
    };
    row.map(CredentialRow::into_credential).transpose()
}

pub(super) async fn list_all(
    store: &PostgresStorage,
    tenant_id: Option<&TenantId>,
) -> Result<Vec<CredentialDef>, StorageError> {
    let rows = match tenant_id {
        Some(tid) => {
            sqlx::query_as::<_, CredentialRow>(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials WHERE tenant_id = $1 OR tenant_id = '' ORDER BY id",
            )
            .bind(tid.as_str())
            .fetch_all(&store.pool)
            .await?
        }
        None => {
            sqlx::query_as::<_, CredentialRow>(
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
    store: &PostgresStorage,
    tenant_id: Option<&TenantId>,
    limit: u32,
) -> Result<Vec<CredentialDef>, StorageError> {
    let cap = i64::from(limit.min(1000));
    let rows = match tenant_id {
        Some(tid) => {
            sqlx::query_as::<_, CredentialRow>(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials WHERE tenant_id = $1 OR tenant_id = '' ORDER BY id LIMIT $2",
            )
            .bind(tid.as_str())
            .bind(cap)
            .fetch_all(&store.pool)
            .await?
        }
        None => {
            sqlx::query_as::<_, CredentialRow>(
                r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
                  FROM credentials ORDER BY id LIMIT $1",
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
    store: &PostgresStorage,
    tenant_id: Option<&TenantId>,
    after: Option<&str>,
    limit: u32,
) -> Result<Vec<CredentialInventoryEntry>, StorageError> {
    let rows: Vec<CredentialInventoryRow> = sqlx::query_as(
        r#"SELECT id, tenant_id, name, kind, enabled, expires_at, refresh_url,
                  (refresh_token IS NOT NULL) AS has_refresh_token, description, created_at, updated_at
           FROM credentials WHERE ($1::text IS NULL OR tenant_id = $1 OR tenant_id = '')
                    AND id COLLATE "C" >= COALESCE($2::text, '')
                    AND ($2::text IS NULL OR id COLLATE "C" <> $2)
                  ORDER BY id COLLATE "C" LIMIT $3"#,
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
                expires_at: row.expires_at,
                refresh_url: row.refresh_url,
                has_refresh_token: row.has_refresh_token,
                description: row.description,
                created_at: row.created_at,
                updated_at: row.updated_at,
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
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
    refresh_url: Option<String>,
    has_refresh_token: bool,
    description: Option<String>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: chrono::DateTime<chrono::Utc>,
}

pub(super) async fn update(
    store: &PostgresStorage,
    credential: &CredentialDef,
) -> Result<(), StorageError> {
    sqlx::query(
        r"UPDATE credentials SET tenant_id=$2, name=$3, kind=$4, value=$5,
          expires_at=$6, refresh_url=$7, refresh_token=$8, enabled=$9, description=$10,
          updated_at=NOW(),
          refresh_failures=0, refresh_claimed_until=NULL
          WHERE id=$1",
    )
    .bind(&credential.id)
    .bind(&credential.tenant_id)
    .bind(&credential.name)
    .bind(credential.kind.to_string())
    .bind(credential.value.expose().to_string())
    .bind(credential.expires_at)
    .bind(&credential.refresh_url)
    .bind(
        credential
            .refresh_token
            .as_ref()
            .map(|s| s.expose().to_string()),
    )
    .bind(credential.enabled)
    .bind(&credential.description)
    .execute(&store.pool)
    .await?;
    Ok(())
}

pub(super) async fn update_cas(
    store: &PostgresStorage,
    credential: &CredentialDef,
    expected_updated_at: chrono::DateTime<chrono::Utc>,
) -> Result<bool, StorageError> {
    let result = sqlx::query(
        r"UPDATE credentials SET tenant_id=$2, name=$3, kind=$4, value=$5,
          expires_at=$6, refresh_url=$7, refresh_token=$8, enabled=$9, description=$10,
          updated_at=GREATEST(NOW(), $11 + INTERVAL '1 microsecond'),
          refresh_failures=0, refresh_claimed_until=NULL
          WHERE id=$1 AND updated_at=$11",
    )
    .bind(&credential.id)
    .bind(&credential.tenant_id)
    .bind(&credential.name)
    .bind(credential.kind.to_string())
    .bind(credential.value.expose().to_string())
    .bind(credential.expires_at)
    .bind(&credential.refresh_url)
    .bind(
        credential
            .refresh_token
            .as_ref()
            .map(|s| s.expose().to_string()),
    )
    .bind(credential.enabled)
    .bind(&credential.description)
    .bind(expected_updated_at)
    .execute(&store.pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

pub(super) async fn claim_refresh(
    store: &PostgresStorage,
    id: &str,
    now: chrono::DateTime<chrono::Utc>,
    lease_until: chrono::DateTime<chrono::Utc>,
) -> Result<bool, StorageError> {
    // L2-09: expiry is judged on the database clock; the caller's times
    // only supply the lease duration (see `try_acquire_poll_lease`).
    let result = sqlx::query(
        r"UPDATE credentials SET refresh_claimed_until = NOW() + ($2::timestamptz - $3::timestamptz)
          WHERE id = $1 AND (refresh_claimed_until IS NULL OR refresh_claimed_until < NOW())",
    )
    .bind(id)
    .bind(lease_until)
    .bind(now)
    .execute(&store.pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

pub(super) async fn record_refresh_failure(
    store: &PostgresStorage,
    id: &str,
    now: chrono::DateTime<chrono::Utc>,
    backoff: fn(u32) -> chrono::TimeDelta,
) -> Result<u32, StorageError> {
    let failures: Option<i32> = sqlx::query_scalar(
        r"UPDATE credentials SET refresh_failures = refresh_failures + 1
          WHERE id = $1 RETURNING refresh_failures",
    )
    .bind(id)
    .fetch_optional(&store.pool)
    .await?;
    let failures = u32::try_from(failures.unwrap_or(0)).unwrap_or(0);
    let retry_at = now.checked_add_signed(backoff(failures)).unwrap_or(now);
    sqlx::query("UPDATE credentials SET refresh_claimed_until = $2 WHERE id = $1")
        .bind(id)
        .bind(retry_at)
        .execute(&store.pool)
        .await?;
    Ok(failures)
}

pub(super) async fn reset_refresh_failures(
    store: &PostgresStorage,
    id: &str,
) -> Result<(), StorageError> {
    sqlx::query(
        "UPDATE credentials SET refresh_failures = 0, refresh_claimed_until = NULL WHERE id = $1",
    )
    .bind(id)
    .execute(&store.pool)
    .await?;
    Ok(())
}

pub(super) async fn delete(store: &PostgresStorage, id: &str) -> Result<(), StorageError> {
    sqlx::query("DELETE FROM credentials WHERE id = $1")
        .bind(id)
        .execute(&store.pool)
        .await?;
    Ok(())
}

pub(super) async fn list_due_for_refresh(
    store: &PostgresStorage,
    threshold: std::time::Duration,
) -> Result<Vec<CredentialDef>, StorageError> {
    let cutoff = chrono::Utc::now()
        + chrono::Duration::from_std(threshold).unwrap_or(chrono::Duration::seconds(300));
    let rows = sqlx::query_as::<_, CredentialRow>(
        r"SELECT id, tenant_id, name, kind, value, expires_at, refresh_url, refresh_token, enabled, description, created_at, updated_at
          FROM credentials
          WHERE kind = 'oauth2' AND enabled = TRUE
            AND refresh_url IS NOT NULL AND refresh_token IS NOT NULL
            AND expires_at IS NOT NULL AND expires_at <= $1
            AND (refresh_claimed_until IS NULL OR refresh_claimed_until < NOW())
          ORDER BY refresh_failures, expires_at
          LIMIT $2",
    )
    .bind(cutoff)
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
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
    refresh_url: Option<String>,
    refresh_token: Option<String>,
    enabled: bool,
    description: Option<String>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: chrono::DateTime<chrono::Utc>,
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
            expires_at: self.expires_at,
            refresh_url: self.refresh_url,
            refresh_token: self
                .refresh_token
                .map(orch8_types::config::SecretString::new),
            enabled: self.enabled,
            description: self.description,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

/// Legacy server credential authority, bound to one original claim snapshot.
pub(super) async fn get_for_claim(
    store: &PostgresStorage,
    instance: orch8_types::ids::InstanceId,
    tenant: &TenantId,
    token: chrono::DateTime<chrono::Utc>,
    id: &str,
) -> Result<crate::ClaimedRead<Option<CredentialDef>>, StorageError> {
    let mut tx = store
        .pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let valid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM task_instances WHERE id=$1 AND tenant_id=$2 AND state='running' AND claimed_at=$3)")
        .bind(instance.into_uuid()).bind(tenant.as_str()).bind(token).fetch_one(&mut *tx).await?;
    if !valid {
        tx.rollback().await?;
        return Ok(crate::ClaimedRead::Lost);
    }
    let row:Option<CredentialRow>=sqlx::query_as("SELECT id,tenant_id,name,kind,value,expires_at,refresh_url,refresh_token,enabled,description,created_at,updated_at FROM credentials WHERE id=$1 AND (tenant_id=$2 OR tenant_id='')")
        .bind(id).bind(tenant.as_str()).fetch_optional(&mut *tx).await?;
    let credential = row.map(CredentialRow::into_credential).transpose()?;
    tx.commit().await?;
    Ok(crate::ClaimedRead::Value(credential))
}
