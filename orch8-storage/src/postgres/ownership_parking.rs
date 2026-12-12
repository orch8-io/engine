//! Native authority locks for the shared narrow parking transaction.
type Store = super::PostgresStorage;
type Tx = sqlx::Transaction<'static, sqlx::Postgres>;
type DbJson = serde_json::Value;
type DbId = uuid::Uuid;
fn db_id(id: uuid::Uuid) -> DbId {
    id
}
fn db_time(time: chrono::DateTime<chrono::Utc>) -> chrono::DateTime<chrono::Utc> {
    time
}
fn sql(text: &str) -> String {
    text.replace('?', "$")
}
#[allow(clippy::unnecessary_wraps)]
fn open_json(value: DbJson) -> Result<serde_json::Value, StorageError> {
    Ok(value)
}
async fn begin(store: &Store) -> Result<Tx, StorageError> {
    Ok(store.pool.begin().await?)
}
type OwnerRow = (DbId, DbJson, i64, DbId, String);
async fn lock_owners(tx: &mut Tx, command: &OwnershipPark) -> Result<Vec<OwnerRow>, StorageError> {
    // Serialize absent enrollment first, then acquire every existing owner in
    // one stable order. Never lock an observed historical owner ahead of a
    // different current owner that was enrolled after the observation.
    super::portable_effects::lock_instance_on(tx, &command.tenant_id, command.instance_id).await?;
    Ok(sqlx::query_as(
        "SELECT ce.continuity_id,ce.record,ce.epoch,ce.owner_runtime_id,ce.state
         FROM continuity_executions ce WHERE ce.tenant_id=$1 AND (
             ce.continuity_id=$2 OR ce.record->>'current_instance_id'=$3
             OR EXISTS(SELECT 1 FROM continuity_locations cl WHERE cl.tenant_id=ce.tenant_id AND cl.continuity_id=ce.continuity_id AND cl.instance_id=$4)
             OR EXISTS(SELECT 1 FROM capsule_effect_imports p WHERE p.tenant_id=ce.tenant_id AND p.continuity_id=ce.continuity_id AND p.instance_id=$4))
         ORDER BY ce.continuity_id FOR UPDATE",
    ).bind(command.tenant_id.as_str()).bind(command.observed_owner.continuity_id.into_uuid())
     .bind(command.instance_id.to_string()).bind(command.instance_id.into_uuid()).fetch_all(&mut **tx).await?)
}
fn native_lock_sql() -> String {
    "SELECT id FROM task_instances WHERE id=$1 AND tenant_id=$2 FOR UPDATE".into()
}
async fn native_writable(tx: &mut Tx, command: &OwnershipPark) -> Result<bool, StorageError> {
    super::step_counter::native_writable_on(tx, &command.tenant_id, command.instance_id).await
}
fn park_sql() -> String {
    "UPDATE task_instances SET state=$5,next_fire_at=$6,updated_at=$7,deadline_at=NULL
     WHERE id=$1 AND tenant_id=$2 AND state='running' AND claimed_at=$3
       AND (context#>>'{runtime,run_id}') IS NOT DISTINCT FROM $4::text"
        .into()
}
include!("../ownership_parking_impl.rs");
