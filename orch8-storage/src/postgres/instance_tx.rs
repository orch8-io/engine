type Store = super::PostgresStorage;
type Tx = sqlx::Transaction<'static, sqlx::Postgres>;
type DbJson = serde_json::Value;
type DbId = uuid::Uuid;
fn db_id(id: uuid::Uuid) -> uuid::Uuid {
    id
}
fn db_time(time: chrono::DateTime<chrono::Utc>) -> chrono::DateTime<chrono::Utc> {
    time
}
fn sql(text: &str) -> String {
    text.replace('?', "$")
}
#[allow(clippy::unnecessary_wraps)] // Same encoding contract as the SQLite adapter.
fn json(value: serde_json::Value) -> Result<serde_json::Value, orch8_types::error::StorageError> {
    Ok(value)
}
#[allow(clippy::unnecessary_wraps)]
fn open_json(
    value: serde_json::Value,
) -> Result<serde_json::Value, orch8_types::error::StorageError> {
    Ok(value)
}
fn encode_context(
    context: &orch8_types::context::ExecutionContext,
) -> Result<serde_json::Value, orch8_types::error::StorageError> {
    super::json_encoding::encode_context(context)
}
async fn begin(store: &Store) -> Result<Tx, orch8_types::error::StorageError> {
    Ok(store.pool.begin().await?)
}
fn lock_sql() -> String {
    "SELECT * FROM task_instances WHERE id=$1 AND tenant_id=$2 FOR UPDATE".into()
}
async fn lock_authority(
    tx: &mut Tx,
    tenant: &TenantId,
    instance: InstanceId,
) -> Result<bool, StorageError> {
    super::step_counter::lock_ownership_on(tx, tenant, instance).await
}
async fn native_writable(
    tx: &mut Tx,
    tenant: &TenantId,
    instance: InstanceId,
) -> Result<bool, StorageError> {
    super::step_counter::native_writable_on(tx, tenant, instance).await
}
fn decode_instance(
    row: &sqlx::postgres::PgRow,
) -> Result<orch8_types::instance::TaskInstance, orch8_types::error::StorageError> {
    use sqlx::FromRow as _;
    super::rows::InstanceRow::from_row(row)?.into_instance()
}
async fn insert_signal(
    tx: &mut Tx,
    signal: &orch8_types::signal::Signal,
) -> Result<(), orch8_types::error::StorageError> {
    super::signals::insert_on(&mut **tx, signal).await
}
fn child_lock_suffix() -> &'static str {
    " FOR UPDATE"
}
fn stored_deadline(
    row: &sqlx::postgres::PgRow,
) -> Result<Option<chrono::DateTime<chrono::Utc>>, orch8_types::error::StorageError> {
    use sqlx::Row as _;
    Ok(row.try_get("deadline_at")?)
}
include!("../instance_tx_impl.rs");
