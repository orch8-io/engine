// Trait impl methods are exempt from `too_many_arguments`/`type_complexity`
// (clippy skips lints on a signature the impl doesn't control), but these
// free functions -- extracted from what used to be trait impl bodies -- are
// not, so the allows that used to be implicit must be explicit here.
#![allow(clippy::too_many_arguments, clippy::type_complexity)]

use chrono::DateTime;
use chrono::Utc;

use orch8_types::error::StorageError;
use orch8_types::rollback::RollbackPolicy;

pub(super) async fn read_rollback_policy<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    tenant_id: &str,
    sequence_name: &str,
) -> Result<Option<RollbackPolicy>, StorageError> {
    let row: Option<(i64, String, String, f64, i32, bool, i32, i32, Option<String>, i32, DateTime<Utc>, DateTime<Utc>)> = sqlx::query_as(
        "SELECT id, tenant_id, sequence_name, error_rate_threshold, time_window_secs, enabled, COALESCE(cooldown_secs, 3600), COALESCE(confirmation_window_secs, 60), webhook_url, min_samples, created_at, updated_at FROM rollback_policies WHERE tenant_id = $1 AND sequence_name = $2"
    )
    .bind(tenant_id)
    .bind(sequence_name)
    .fetch_optional(executor)
    .await?;
    Ok(row.map(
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
        )| {
            orch8_types::rollback::RollbackPolicy {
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
            }
        },
    ))
}

pub(super) fn rate_from(failed: i64, total: i64) -> Option<f64> {
    if total > 0 {
        #[allow(clippy::cast_precision_loss)]
        Some(failed as f64 / total as f64)
    } else {
        None
    }
}
