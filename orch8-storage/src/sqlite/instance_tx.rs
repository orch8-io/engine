type Store = super::SqliteStorage;
type Tx = sqlx::Transaction<'static, sqlx::Sqlite>;
type DbJson = String;
type DbId = String;
fn db_id(id: uuid::Uuid) -> String {
    id.to_string()
}
fn db_time(time: chrono::DateTime<chrono::Utc>) -> String {
    super::helpers::ts(time)
}
fn sql(text: &str) -> String {
    text.into()
}
#[allow(clippy::needless_pass_by_value)] // Shared backend codec API consumes owned database values.
fn json(value: serde_json::Value) -> Result<String, orch8_types::error::StorageError> {
    Ok(serde_json::to_string(&value)?)
}
#[allow(clippy::needless_pass_by_value)] // Shared backend codec API consumes owned database values.
fn open_json(value: String) -> Result<serde_json::Value, orch8_types::error::StorageError> {
    Ok(serde_json::from_str(&value)?)
}
fn encode_context(
    context: &orch8_types::context::ExecutionContext,
) -> Result<String, orch8_types::error::StorageError> {
    Ok(serde_json::to_string(context)?)
}
async fn begin(store: &Store) -> Result<Tx, orch8_types::error::StorageError> {
    super::helpers::begin_immediate(&store.pool).await
}
fn lock_sql() -> String {
    "SELECT * FROM task_instances WHERE id=?1 AND tenant_id=?2".into()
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
    row: &sqlx::sqlite::SqliteRow,
) -> Result<orch8_types::instance::TaskInstance, orch8_types::error::StorageError> {
    super::helpers::row_to_instance(row)
}
async fn insert_signal(
    tx: &mut Tx,
    signal: &orch8_types::signal::Signal,
) -> Result<(), orch8_types::error::StorageError> {
    super::signals::bind_signal_insert(sqlx::query(super::signals::SIGNAL_INSERT_SQL), signal)?
        .execute(&mut **tx)
        .await?;
    Ok(())
}
fn child_lock_suffix() -> &'static str {
    ""
}
fn stored_deadline(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<Option<chrono::DateTime<chrono::Utc>>, orch8_types::error::StorageError> {
    use sqlx::Row as _;
    super::helpers::parse_ts_opt(row.try_get::<Option<String>, _>("deadline_at")?)
}
include!("../instance_tx_impl.rs");
