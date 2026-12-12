// Trait impl methods are exempt from `too_many_arguments`/`type_complexity`
// (clippy skips lints on a signature the impl doesn't control), but these
// free functions -- extracted from what used to be trait impl bodies -- are
// not, so the allows that used to be implicit must be explicit here.
#![allow(clippy::too_many_arguments, clippy::type_complexity)]

use super::helpers::parse_ts;
use orch8_types::error::StorageError;
use orch8_types::rollback::RollbackPolicy;

pub(super) async fn read_rollback_policy<'e>(
    executor: impl sqlx::SqliteExecutor<'e>,
    tenant_id: &str,
    sequence_name: &str,
) -> Result<Option<RollbackPolicy>, StorageError> {
    let row: Option<(i64, String, String, f64, i32, i32, i32, i32, Option<String>, i32, String, String)> = sqlx::query_as(
        "SELECT id, tenant_id, sequence_name, error_rate_threshold, time_window_secs, enabled, cooldown_secs, confirmation_window_secs, webhook_url, min_samples, created_at, updated_at
         FROM rollback_policies WHERE tenant_id = ? AND sequence_name = ?"
    )
    .bind(tenant_id)
    .bind(sequence_name)
    .fetch_optional(executor)
    .await?;
    row.map(
        |(
            id,
            tenant_id,
            sequence_name,
            error_rate_threshold,
            time_window_secs,
            enabled,
            cooldown_secs,
            confirmation_window_secs,
            webhook_url,
            min_samples,
            created_at,
            updated_at,
        )|
         -> Result<orch8_types::rollback::RollbackPolicy, StorageError> {
            Ok(orch8_types::rollback::RollbackPolicy {
                id,
                tenant_id,
                sequence_name,
                error_rate_threshold,
                time_window_secs,
                enabled: enabled != 0,
                cooldown_secs,
                confirmation_window_secs,
                webhook_url,
                min_samples,
                created_at: parse_ts(&created_at)?,
                updated_at: parse_ts(&updated_at)?,
            })
        },
    )
    .transpose()
}
