use sqlx::Row;

use orch8_types::error::StorageError;
use orch8_types::worker::WorkerVersionPin;
use orch8_types::worker::WorkerVersionRollout;

/// Read the pin after acquiring the same transaction-level fence as pin writers.
pub(super) async fn admits_claim(
    conn: &mut sqlx::PgConnection,
    request: &crate::worker_claim::WorkerClaimRequest,
) -> Result<bool, StorageError> {
    // Shared workers consult only the unscoped pin, even when claiming a tenant's task.
    let tenant_id = request
        .tenant_id
        .as_ref()
        .map_or("", orch8_types::ids::TenantId::as_str);
    // Use a separate statement so PostgreSQL takes the read snapshot after
    // waiting for an in-progress promotion to commit.
    lock_admission_key(conn, tenant_id, &request.handler_name, false).await?;
    let minimum: Option<String> = sqlx::query_scalar(
        "SELECT min_version FROM worker_version_pins WHERE tenant_id=$1 AND handler_name=$2 AND active",
    )
    .bind(tenant_id)
    .bind(&request.handler_name)
    .fetch_optional(conn)
    .await?;
    Ok(orch8_types::worker::version_admits(
        request.version.as_deref(),
        minimum.as_deref(),
    ))
}

// A row lock alone cannot protect a route whose pin has never been created.
pub(super) async fn lock_admission_key(
    conn: &mut sqlx::PgConnection,
    tenant_id: &str,
    handler: &str,
    writer: bool,
) -> Result<(), StorageError> {
    let query = if writer {
        "SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array($1::text, $2::text)::text, 654810291))"
    } else {
        "SELECT pg_advisory_xact_lock_shared(hashtextextended(jsonb_build_array($1::text, $2::text)::text, 654810291))"
    };
    sqlx::query(query)
        .bind(tenant_id)
        .bind(handler)
        .execute(conn)
        .await?;
    Ok(())
}

pub(super) fn row_to_pin(row: &sqlx::postgres::PgRow) -> WorkerVersionPin {
    WorkerVersionPin {
        tenant_id: row.get("tenant_id"),
        handler_name: row.get("handler_name"),
        min_version: row.get("min_version"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

pub(super) const ROLLOUT_COLUMNS: &str = "tenant_id, handler_name,
    CASE WHEN active THEN min_version END AS active_min_version,
    staged_min_version, previous_min_version, can_rollback, rollout_revision, updated_at";

pub(super) fn row_to_rollout(row: &sqlx::postgres::PgRow) -> WorkerVersionRollout {
    WorkerVersionRollout {
        tenant_id: row.get("tenant_id"),
        handler_name: row.get("handler_name"),
        active_min_version: row.get("active_min_version"),
        staged_min_version: row.get("staged_min_version"),
        previous_min_version: row.get("previous_min_version"),
        can_rollback: row.get("can_rollback"),
        revision: row.get("rollout_revision"),
        updated_at: row.get("updated_at"),
    }
}
