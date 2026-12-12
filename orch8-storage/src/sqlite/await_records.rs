type Store = super::SqliteStorage;
type Tx<'a> = sqlx::Transaction<'a, sqlx::Sqlite>;
type DbJson = String;
fn db_id(id: uuid::Uuid) -> String {
    id.to_string()
}
fn db_time(at: chrono::DateTime<chrono::Utc>) -> String {
    super::helpers::ts(at)
}
fn sql(query: &str) -> String {
    query.into()
}
fn encode(
    record: &orch8_types::await_record::AwaitRecord,
) -> Result<DbJson, orch8_types::error::StorageError> {
    Ok(serde_json::to_string(record)?)
}
#[allow(clippy::needless_pass_by_value)] // Shared backend codec API consumes owned database values.
fn decode(
    value: DbJson,
) -> Result<orch8_types::await_record::AwaitRecord, orch8_types::error::StorageError> {
    Ok(serde_json::from_str(&value)?)
}
include!("../await_records_impl.rs");
