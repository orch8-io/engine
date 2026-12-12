type Store = super::PostgresStorage;
type Tx<'a> = sqlx::Transaction<'a, sqlx::Postgres>;
type DbJson = serde_json::Value;
fn db_id(id: uuid::Uuid) -> uuid::Uuid {
    id
}
fn db_time(at: chrono::DateTime<chrono::Utc>) -> chrono::DateTime<chrono::Utc> {
    at
}
fn sql(query: &str) -> String {
    query.replace('?', "$")
}
fn encode(
    record: &orch8_types::await_record::AwaitRecord,
) -> Result<DbJson, orch8_types::error::StorageError> {
    Ok(serde_json::to_value(record)?)
}
fn decode(
    value: DbJson,
) -> Result<orch8_types::await_record::AwaitRecord, orch8_types::error::StorageError> {
    Ok(serde_json::from_value(value)?)
}
include!("../await_records_impl.rs");
