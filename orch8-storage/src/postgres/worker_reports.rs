//! Lease-fenced atomic application of accepted worker report side effects.

use crate::worker_report::WorkerReportClaim;
use crate::worker_report::WorkerReportSubmission;
use crate::worker_report::invalid;

use orch8_types::error::StorageError;
use sqlx::Row;

pub(super) async fn insert_on(
    conn: &mut sqlx::PgConnection,
    report: &WorkerReportSubmission,
) -> Result<(), StorageError> {
    let scope = report.scope();
    let generation = super::breaker_order::reserve_on(conn, &scope.tenant, &scope.handler).await?;
    sqlx::query("INSERT INTO worker_report_intents(id,tenant_id,task_id,instance_id,claim_epoch,kind,continuity_id,record,breaker_applied,created_at,breaker_generation) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)")
        .bind(scope.id).bind(scope.tenant.as_str()).bind(scope.task).bind(scope.instance.into_uuid())
        .bind(crate::worker_claim::sql_counter(scope.claim.claim_epoch)?).bind(scope.kind.as_str()).bind(scope.continuity.map(orch8_types::continuity::ContinuityId::into_uuid))
        .bind(serde_json::to_value(report)?).bind(!scope.accounting_required).bind(scope.created_at).bind(generation).execute(&mut *conn).await?;
    Ok(())
}

pub(super) async fn locked_on(
    conn: &mut sqlx::PgConnection,
    claim: &WorkerReportClaim,
) -> Result<Option<(bool, bool)>, StorageError> {
    let row = sqlx::query("SELECT record,report_applied,breaker_applied,breaker_generation FROM worker_report_intents WHERE id=$1 AND tenant_id=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND acked=FALSE FOR UPDATE")
        .bind(claim.report.scope().id).bind(claim.report.scope().tenant.as_str()).bind(claim.lease_token).fetch_optional(&mut *conn).await?;
    let Some(row) = row else { return Ok(None) };
    let stored: WorkerReportSubmission = serde_json::from_value(row.get("record"))?;
    if stored.scope() != claim.report.scope()
        || row.get::<i64, _>("breaker_generation") != claim.breaker_generation
    {
        return Err(invalid());
    }
    Ok(Some((
        row.get("report_applied"),
        row.get("breaker_applied"),
    )))
}
