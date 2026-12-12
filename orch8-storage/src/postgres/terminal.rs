type Db = sqlx::Postgres;
type DbId = uuid::Uuid;
type Store = super::PostgresStorage;
type Tx = sqlx::Transaction<'static, sqlx::Postgres>;
fn db_id(id: uuid::Uuid) -> uuid::Uuid {
    id
}
fn db_time(time: chrono::DateTime<chrono::Utc>) -> chrono::DateTime<chrono::Utc> {
    time
}
pub(super) fn sql(text: &str) -> String {
    text.replace('?', "$")
}
async fn begin(store: &Store) -> Result<Tx, orch8_types::error::StorageError> {
    Ok(store.pool.begin().await?)
}
fn decode_snapshot(
    row: &sqlx::postgres::PgRow,
) -> Result<orch8_types::terminal::TerminalSnapshot, orch8_types::error::StorageError> {
    use sqlx::Row;
    let mut value: serde_json::Value = row.try_get("record")?;
    let context = super::json_encoding::decode_context(value["instance"]["context"].take())?;
    value["instance"]["context"] = serde_json::to_value(context)?;
    if let Some(sequence) = value.get_mut("sequence").filter(|s| !s.is_null()) {
        let definition = sequence["definition"].take();
        if definition.is_array() {
            sequence["blocks"] = definition;
        } else if let Some(fields) = definition.as_object() {
            for (key, field) in fields {
                sequence[key] = field.clone();
            }
        }
    }
    if let Some(outputs) = value["outputs"].as_array_mut() {
        for output in outputs {
            let encoding = output["output_encoding"].as_str().map(str::to_string);
            output["output"] =
                super::json_encoding::decode(output["output"].take(), encoding.as_deref())?;
        }
    }
    Ok(serde_json::from_value(value)?)
}

fn claim_sql() -> String {
    "SELECT i.tenant_id,i.instance_id,i.transition_version,i.policy,s.record FROM terminal_intents i JOIN terminal_snapshots s USING(tenant_id,instance_id,transition_version) WHERE i.status IN ('pending','claimed') AND (i.lease_until IS NULL OR i.lease_until <= ?1) AND (i.policy <> 'cleanup' OR NOT EXISTS(SELECT 1 FROM terminal_intents c WHERE c.tenant_id=i.tenant_id AND c.instance_id=i.instance_id AND c.transition_version=i.transition_version AND c.policy='compensation' AND c.status NOT IN ('done','ambiguous'))) ORDER BY i.transition_version,i.instance_id,CASE i.policy WHEN 'parent_wake' THEN 0 WHEN 'compensation' THEN 1 ELSE 2 END LIMIT ?2 FOR UPDATE OF i SKIP LOCKED".replace('?', "$")
}
fn renew_sql() -> String {
    sql(
        "UPDATE terminal_intents SET lease_until=?6 WHERE tenant_id=?1 AND instance_id=?2 AND transition_version=?3 AND policy=?4 AND claim_token=?5 AND status='claimed' AND lease_until > ?7 AND EXISTS(SELECT 1 FROM task_instances t WHERE t.id=?2 AND t.tenant_id=?1 AND t.state=?9 AND NOT EXISTS(SELECT 1 FROM terminal_snapshots newer WHERE newer.instance_id=?2 AND newer.tenant_id=?1 AND newer.transition_version>?3) AND t.context #>> '{runtime,run_id}' IS NOT DISTINCT FROM ?8)",
    )
}
fn source_lock_sql() -> String {
    sql("SELECT id FROM task_instances WHERE id=?1 AND tenant_id=?2 FOR UPDATE")
}
include!("../terminal_impl.rs");

fn record_value(
    row: &sqlx::postgres::PgRow,
    column: &str,
) -> Result<serde_json::Value, orch8_types::error::StorageError> {
    use sqlx::Row;
    Ok(row.try_get(column)?)
}
fn output_value(
    mut value: serde_json::Value,
) -> Result<orch8_types::output::BlockOutput, orch8_types::error::StorageError> {
    let encoding = value["output_encoding"].as_str().map(str::to_owned);
    value["output"] = super::json_encoding::decode(value["output"].take(), encoding.as_deref())?;
    Ok(serde_json::from_value(value)?)
}

fn recoverable_generation_sql() -> String {
    sql("SELECT EXISTS(SELECT 1 FROM task_instances t WHERE t.tenant_id=?1 AND t.id=?2 AND t.state=?3 AND t.context #>> '{runtime,run_id}' IS NOT DISTINCT FROM ?4
 AND NOT EXISTS(SELECT 1 FROM terminal_snapshots newer WHERE newer.tenant_id=t.tenant_id AND newer.instance_id=t.id AND newer.transition_version>?5)
 AND NOT EXISTS(SELECT 1 FROM readonly_instance_history h WHERE h.instance_id=t.id)
 AND NOT EXISTS(SELECT 1 FROM physical_instance_retirements r WHERE r.instance_id=t.id)
 AND NOT EXISTS(SELECT 1 FROM delegation_proxy_instances proxy WHERE proxy.instance_id=t.id)
 AND (EXISTS(SELECT 1 FROM continuity_executions local WHERE local.tenant_id=t.tenant_id AND local.record->>'current_instance_id'=t.id::text)
 OR NOT EXISTS(SELECT 1 FROM continuity_executions ce WHERE ce.tenant_id=t.tenant_id AND (ce.record->>'current_instance_id'=t.id::text
 OR EXISTS(SELECT 1 FROM continuity_locations location WHERE location.tenant_id=ce.tenant_id AND location.continuity_id=ce.continuity_id AND location.instance_id=t.id)
 OR EXISTS(SELECT 1 FROM capsule_effect_imports imported WHERE imported.tenant_id=ce.tenant_id AND imported.continuity_id=ce.continuity_id AND imported.instance_id=t.id)))))")
}
