type Db = sqlx::Sqlite;
type DbId = String;
type Store = super::SqliteStorage;
type Tx = sqlx::Transaction<'static, sqlx::Sqlite>;
fn db_id(id: uuid::Uuid) -> String {
    id.to_string()
}
pub(super) fn db_time(time: chrono::DateTime<chrono::Utc>) -> String {
    super::helpers::ts(time)
}
pub(super) fn sql(text: &str) -> String {
    text.into()
}
async fn begin(store: &Store) -> Result<Tx, orch8_types::error::StorageError> {
    super::helpers::begin_immediate(&store.pool).await
}
fn decode_snapshot(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<orch8_types::terminal::TerminalSnapshot, orch8_types::error::StorageError> {
    use sqlx::Row;
    Ok(serde_json::from_str(&row.try_get::<String, _>("record")?)?)
}
fn claim_sql() -> String {
    "SELECT i.tenant_id,i.instance_id,i.transition_version,i.policy,s.record FROM terminal_intents i JOIN terminal_snapshots s USING(tenant_id,instance_id,transition_version) WHERE i.status IN ('pending','claimed') AND (i.lease_until IS NULL OR i.lease_until <= ?1) AND (i.policy <> 'cleanup' OR NOT EXISTS(SELECT 1 FROM terminal_intents c WHERE c.tenant_id=i.tenant_id AND c.instance_id=i.instance_id AND c.transition_version=i.transition_version AND c.policy='compensation' AND c.status NOT IN ('done','ambiguous'))) ORDER BY i.transition_version,i.instance_id,CASE i.policy WHEN 'parent_wake' THEN 0 WHEN 'compensation' THEN 1 ELSE 2 END LIMIT ?2".into()
}
fn renew_sql() -> String {
    sql(
        "UPDATE terminal_intents SET lease_until=?6 WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4 AND claim_token=?5 AND status='claimed' AND lease_until > ?7 AND EXISTS(SELECT 1 FROM task_instances t WHERE t.id=?2 AND t.tenant_id=?1 AND t.state=?9 AND NOT EXISTS(SELECT 1 FROM terminal_snapshots newer WHERE newer.instance_id=?2 AND newer.tenant_id=?1 AND newer.transition_version>?3) AND json_extract(t.context,'$.runtime.run_id') IS ?8)",
    )
}
fn source_lock_sql() -> String {
    sql("SELECT id FROM task_instances WHERE id=?1 AND tenant_id=?2")
}
include!("../terminal_impl.rs");

fn record_value(
    row: &sqlx::sqlite::SqliteRow,
    column: &str,
) -> Result<serde_json::Value, orch8_types::error::StorageError> {
    use sqlx::Row;
    Ok(serde_json::from_str(&row.try_get::<String, _>(column)?)?)
}
fn output_value(
    value: serde_json::Value,
) -> Result<orch8_types::output::BlockOutput, orch8_types::error::StorageError> {
    Ok(serde_json::from_value(value)?)
}

fn recoverable_generation_sql() -> String {
    sql(&format!("SELECT EXISTS(SELECT 1 FROM task_instances t WHERE t.tenant_id=?1 AND t.id=?2 AND t.state=?3 AND json_extract(t.context,'$.runtime.run_id') IS ?4
 AND NOT EXISTS(SELECT 1 FROM terminal_snapshots newer WHERE newer.tenant_id=t.tenant_id AND newer.instance_id=t.id AND newer.transition_version>?5)
 AND NOT EXISTS(SELECT 1 FROM readonly_instance_history h WHERE h.instance_id=t.id)
 AND NOT EXISTS(SELECT 1 FROM physical_instance_retirements r WHERE r.instance_id=t.id)
 AND NOT EXISTS(SELECT 1 FROM delegation_proxy_instances proxy WHERE proxy.instance_id=t.id)
 AND (EXISTS(SELECT 1 FROM continuity_executions local WHERE local.tenant_id=t.tenant_id AND json_extract(local.record,'$.current_instance_id')=t.id)
 OR NOT EXISTS(SELECT 1 FROM continuity_executions ce WHERE ce.tenant_id=t.tenant_id AND (json_extract(ce.record,'$.current_instance_id')=t.id
 OR EXISTS(SELECT 1 FROM continuity_locations location WHERE location.tenant_id=ce.tenant_id AND location.continuity_id=ce.continuity_id AND location.instance_id=t.id)
 OR EXISTS(SELECT 1 FROM capsule_effect_imports imported WHERE imported.tenant_id=ce.tenant_id AND imported.continuity_id=ce.continuity_id AND imported.instance_id=t.id)))) AND ({admission}))", admission = super::mobile_execution::ADMISSION.replace("task_instances.", "t.")))
}
