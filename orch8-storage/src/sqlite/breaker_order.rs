//! Durable allocation and application ordering shared by all breaker writers.
use orch8_types::{error::StorageError, ids::TenantId};

pub(super) async fn reserve_on(
    conn: &mut sqlx::SqliteConnection,
    tenant: &TenantId,
    handler: &str,
) -> Result<i64, StorageError> {
    Ok(sqlx::query_scalar("INSERT INTO circuit_breaker_order(tenant_id,handler,allocated_generation,applied_generation) VALUES(?1,?2,1,0) ON CONFLICT(tenant_id,handler) DO UPDATE SET allocated_generation=circuit_breaker_order.allocated_generation+1 RETURNING allocated_generation").bind(tenant.as_str()).bind(handler).fetch_one(conn).await?)
}
pub(super) async fn applied_on(
    conn: &mut sqlx::SqliteConnection,
    tenant: &TenantId,
    handler: &str,
) -> Result<i64, StorageError> {
    Ok(sqlx::query_scalar(
        "SELECT applied_generation FROM circuit_breaker_order WHERE tenant_id=?1 AND handler=?2",
    )
    .bind(tenant.as_str())
    .bind(handler)
    .fetch_one(conn)
    .await?)
}
pub(super) async fn mark_on(
    conn: &mut sqlx::SqliteConnection,
    tenant: &TenantId,
    handler: &str,
    generation: i64,
) -> Result<(), StorageError> {
    sqlx::query("UPDATE circuit_breaker_order SET applied_generation=?3 WHERE tenant_id=?1 AND handler=?2 AND applied_generation<=?3").bind(tenant.as_str()).bind(handler).bind(generation).execute(conn).await?;
    Ok(())
}
