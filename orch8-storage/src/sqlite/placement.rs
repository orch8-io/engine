//! Tenant placement policies, global rate budgets, and the pending-task
//! backlog grouping used by the autoscaling metrics (Postgres migration 098).

use sqlx::Row;

use orch8_types::error::StorageError;

use orch8_types::placement::RateBudget;

use super::helpers::parse_ts;

pub(super) fn row_to_budget(row: &sqlx::sqlite::SqliteRow) -> Result<RateBudget, StorageError> {
    Ok(RateBudget {
        tenant_id: row.get("tenant_id"),
        key: row.get("budget_key"),
        capacity: u32::try_from(row.get::<i64, _>("capacity")).unwrap_or(1),
        refill_per_sec: row.get("refill_per_sec"),
        tokens: row.get("tokens"),
        updated_at: parse_ts(row.get::<&str, _>("updated_at"))?,
    })
}

pub(super) const BUDGET_COLUMNS: &str =
    "tenant_id, budget_key, capacity, refill_per_sec, tokens, updated_at";
