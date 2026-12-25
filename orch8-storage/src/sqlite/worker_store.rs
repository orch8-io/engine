//! Native sqlite implementation of `WorkerStore`.

use super::SqliteStorage;
use super::finish_transaction;
use super::helpers::begin_immediate;
use super::helpers::parse_ts;
use super::helpers::row_to_worker_task;
use super::helpers::ts;

use super::async_trait;
use super::helpers;
use super::misc;

use super::worker_claim;
use super::worker_commands;

use super::worker_invocations;
use super::workers;
use crate::restore::WorkerTaskArchive;

use crate::worker_admission::WorkerDispatchPublication as Publication;

use crate::worker_claim::WorkerIssuedClaim;

use crate::worker_invocation::WorkerInvocationTarget;

use crate::worker_report::WorkerBreakerChange;

use crate::worker_report::WorkerReportClaim;
use crate::worker_report::WorkerReportSubmission;

use chrono::DateTime;
use chrono::Utc;
use orch8_types::delegation_definition::claim::DelegationClaimContext;
use orch8_types::delegation_definition::wire::DefinitionReadScope;
use orch8_types::error::StorageError;
use orch8_types::ids::BlockId;
use orch8_types::ids::ExecutionNodeId;
use orch8_types::ids::InstanceId;
use orch8_types::ids::TenantId;
use orch8_types::instance::Priority;
use orch8_types::instance::TaskInstance;
use orch8_types::placement::QueueDepthRow;

use orch8_types::step_log::StepLog;

use orch8_types::webhook_delivery::WebhookDeliverySummary;
use orch8_types::webhook_outbox::ParkedWebhookSummary;
use orch8_types::webhook_outbox::WebhookOutboxEntry;
use orch8_types::webhook_outbox::WebhookOutboxStatus;
use orch8_types::worker::WorkerAttemptEventKind;
use orch8_types::worker::WorkerClaim;

use orch8_types::worker::WorkerTask;
use orch8_types::worker::WorkerTaskAttemptEvent;

use orch8_types::worker::WorkerVersionRolloutAction;

use sqlx::Row;
use std::collections::HashMap;
use std::time::Duration;
use uuid::Uuid;

#[async_trait]
impl crate::WorkerStore for SqliteStorage {
    async fn accept_reported_worker_completion(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        completion: &crate::worker_outcome::WorkerCompletion,
    ) -> Result<bool, StorageError> {
        if completion.report.is_none() {
            return Err(crate::worker_report::invalid());
        }
        workers::complete(self, task_id, claim, completion).await
    }
    async fn resolve_reported_worker_task(
        &self,
        resolution: &orch8_types::worker::WorkerTaskResolution,
        evidence: &crate::worker_resolution::WorkerResolutionEvidence,
    ) -> Result<bool, StorageError> {
        if evidence.report.is_none() {
            return Err(crate::worker_report::invalid());
        }
        workers::resolve(self, resolution, evidence).await
    }
    async fn claim_worker_reports(
        &self,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
        task: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<crate::worker_report::WorkerReportClaim>, StorageError> {
        use crate::worker_report::invalid;

        let store = self;

        if lease_until <= now || limit > 1000 {
            return Err(invalid());
        }
        let mut tx = begin_immediate(&store.pool).await?;
        let result = async {
        let rows = sqlx::query("SELECT r.id,r.record,r.report_applied,r.breaker_applied,r.breaker_generation FROM worker_report_intents r WHERE r.acked=0 AND (r.lease_until IS NULL OR julianday(r.lease_until)<=julianday(?1)) AND (?2 IS NULL OR r.task_id=?2) AND (r.breaker_applied=1 OR NOT EXISTS(SELECT 1 FROM worker_report_intents earlier WHERE earlier.tenant_id=r.tenant_id AND json_extract(earlier.record,'$.scope.handler')=json_extract(r.record,'$.scope.handler') AND earlier.breaker_applied=0 AND earlier.breaker_generation<r.breaker_generation)) ORDER BY r.created_at,r.id LIMIT ?3")
            .bind(ts(now)).bind(task.map(|id|id.to_string())).bind(i64::from(limit)).fetch_all(&mut *tx).await?;
        let mut claims = Vec::new();
        for row in rows {
            let token = Uuid::now_v7();
            sqlx::query("UPDATE worker_report_intents SET lease_token=?1,lease_until=?2 WHERE id=?3 AND acked=0")
                .bind(token.to_string()).bind(ts(lease_until)).bind(row.get::<String,_>("id")).execute(&mut *tx).await?;
            claims.push(WorkerReportClaim { breaker_generation: row.get("breaker_generation"), report: serde_json::from_str(&row.get::<String,_>("record"))?, lease_token: token, lease_until, report_applied: row.get("report_applied"), breaker_applied: row.get("breaker_applied") });
        }
        Ok(claims)
    }.await;
        super::finish_transaction(tx, result).await
    }
    async fn apply_worker_report(
        &self,
        application: &crate::worker_report::WorkerReportApplication,
    ) -> Result<bool, StorageError> {
        use super::worker_reports::locked_on;

        let store = self;

        application.validate()?;
        let mut tx = begin_immediate(&store.pool).await?;
        let result = async {
        let Some((applied,_)) = locked_on(&mut tx, &application.claim).await? else { return Ok(false) };
        if applied { return Ok(true) }
        if let Some(entry) = &application.provenance {
            let head: Option<String> = sqlx::query_scalar("SELECT h.entry_sha256 FROM provenance_entries h WHERE h.tenant_id=?1 AND h.continuity_id=?2 AND NOT EXISTS(SELECT 1 FROM provenance_entries c WHERE c.tenant_id=h.tenant_id AND c.continuity_id=h.continuity_id AND c.previous_sha256=h.entry_sha256) LIMIT 1")
                .bind(entry.tenant_id.as_str()).bind(entry.continuity_id.to_string()).fetch_optional(&mut *tx).await?;
            if head != entry.previous_sha256 { return Ok(false) }
            sqlx::query("INSERT INTO provenance_entries(id,continuity_id,tenant_id,epoch,entry_sha256,previous_sha256,record,created_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)")
                .bind(entry.id.to_string()).bind(entry.continuity_id.to_string()).bind(entry.tenant_id.as_str()).bind(crate::worker_claim::sql_counter(entry.epoch.get())?)
                .bind(&entry.entry_sha256).bind(&entry.previous_sha256).bind(serde_json::to_string(entry)?).bind(ts(entry.created_at)).execute(&mut *tx).await?;
        }
        let scope=application.claim.report.scope();
        super::step_logs::append_on(&mut tx,scope.instance,&scope.block,&application.logs).await?;
        if let Some(audit)=&application.audit { super::audit::append_on(&mut tx,audit).await?; }
        sqlx::query("UPDATE worker_report_intents SET report_applied=1 WHERE id=?1").bind(scope.id.to_string()).execute(&mut *tx).await?;
        Ok(true)
    }.await;
        super::finish_transaction(tx, result).await
    }
    async fn worker_report_current(
        &self,
        claim: &crate::worker_report::WorkerReportClaim,
    ) -> Result<bool, StorageError> {
        let store = self;

        let scope = claim.report.scope();
        let current: bool = sqlx::query_scalar(
        "SELECT applied_generation<=?3 AND NOT EXISTS(SELECT 1 FROM worker_report_intents WHERE tenant_id=?1 AND json_extract(record,'$.scope.handler')=?2 AND breaker_applied=0 AND breaker_generation<?3) FROM circuit_breaker_order WHERE tenant_id=?1 AND handler=?2",
    )
    .bind(scope.tenant.as_str())
    .bind(&scope.handler)
    .bind(claim.breaker_generation)
    .fetch_one(&store.pool)
    .await?;
        Ok(current)
    }
    async fn worker_report_accounted(
        &self,
        claim: &crate::worker_report::WorkerReportClaim,
    ) -> Result<bool, StorageError> {
        use crate::worker_report::invalid;

        let store = self;

        let row = sqlx::query(
            "SELECT record,breaker_applied FROM worker_report_intents WHERE id=?1 AND tenant_id=?2",
        )
        .bind(claim.report.scope().id.to_string())
        .bind(claim.report.scope().tenant.as_str())
        .fetch_optional(&store.pool)
        .await?
        .ok_or_else(invalid)?;
        let stored: WorkerReportSubmission = serde_json::from_str(&row.get::<String, _>("record"))?;
        if stored.scope() != claim.report.scope() {
            return Err(invalid());
        }
        Ok(row.get("breaker_applied"))
    }
    async fn commit_worker_report_accounting(
        &self,
        claim: &crate::worker_report::WorkerReportClaim,
        change: Option<&crate::worker_report::WorkerBreakerChange>,
    ) -> Result<bool, StorageError> {
        use crate::worker_report::invalid;

        use super::worker_reports::locked_on;

        let store = self;

        if change.is_some_and(|change| !change.matches(claim.report.scope())) {
            return Err(invalid());
        }
        let mut tx = begin_immediate(&store.pool).await?;
        let result=async {
        let Some((report_applied,accounted))=locked_on(&mut tx,claim).await? else { return Ok(false) };
        if !report_applied { return Ok(false) }
        if accounted { return Ok(true) }
        let scope=claim.report.scope();
        let last=super::breaker_order::applied_on(&mut tx,&scope.tenant,&scope.handler).await?;
        if last<=claim.breaker_generation {
        // Existing claims may predate claim ordering. Serialize this check with
        // every accounting writer on the durable breaker-order row.
        let blocked:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM worker_report_intents WHERE tenant_id=?1 AND json_extract(record,'$.scope.handler')=?2 AND breaker_applied=0 AND breaker_generation<?3)")
            .bind(scope.tenant.as_str()).bind(&scope.handler).bind(claim.breaker_generation).fetch_one(&mut *tx).await?;
        if blocked { return Ok(false) }
        if let Some(change)=change { match change {
            WorkerBreakerChange::Upsert(state)=>{
                sqlx::query("INSERT INTO circuit_breakers(tenant_id,handler,state,failure_count,failure_threshold,cooldown_secs,opened_at) VALUES(?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(tenant_id,handler) DO UPDATE SET state=excluded.state,failure_count=excluded.failure_count,failure_threshold=excluded.failure_threshold,cooldown_secs=excluded.cooldown_secs,opened_at=excluded.opened_at")
                    .bind(state.tenant_id.as_str()).bind(&state.handler).bind(state.state.to_string()).bind(i64::from(state.failure_count)).bind(i64::from(state.failure_threshold)).bind(crate::worker_claim::sql_counter(state.cooldown_secs)?).bind(state.opened_at.map(ts)).execute(&mut *tx).await?;
            }
            WorkerBreakerChange::Delete{tenant,handler}=>{sqlx::query("DELETE FROM circuit_breakers WHERE tenant_id=?1 AND handler=?2").bind(tenant.as_str()).bind(handler).execute(&mut *tx).await?;}
        }}
        super::breaker_order::mark_on(&mut tx,&scope.tenant,&scope.handler,claim.breaker_generation).await?;
        }
        sqlx::query("UPDATE worker_report_intents SET breaker_applied=1 WHERE id=?1").bind(claim.report.scope().id.to_string()).execute(&mut *tx).await?;
        Ok(true)
    }.await;
        super::finish_transaction(tx, result).await
    }
    async fn ack_worker_report(
        &self,
        claim: &crate::worker_report::WorkerReportClaim,
    ) -> Result<bool, StorageError> {
        let store = self;

        let changed=sqlx::query("UPDATE worker_report_intents SET acked=1,continuity_id=NULL,lease_token=NULL,lease_until=NULL WHERE id=?1 AND tenant_id=?2 AND lease_token=?3 AND julianday(lease_until)>julianday('now') AND report_applied=1 AND breaker_applied=1 AND acked=0")
        .bind(claim.report.scope().id.to_string()).bind(claim.report.scope().tenant.as_str()).bind(claim.lease_token.to_string()).execute(&store.pool).await?.rows_affected();
        Ok(changed == 1)
    }

    async fn verify_worker_admission(&self) -> Result<(), StorageError> {
        sqlx::query(
            "SELECT task.id FROM worker_tasks task
             JOIN worker_task_invocations invocation ON 1=0
             JOIN worker_task_admissions admission ON 1=0
             WHERE 1=0",
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn claim_worker_tasks_with_authority(
        &self,
        request: &crate::worker_claim::WorkerClaimRequest,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        self.claim_worker_tasks_with_transport(request)
            .await
            .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }
    async fn claim_worker_tasks_with_transport(
        &self,
        request: &crate::worker_claim::WorkerClaimRequest,
    ) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
        request.validate()?;
        let authority = Some(request);
        if let Some(capabilities) = &request.capabilities {
            return workers::claim_matching(
                self,
                &request.handler_name,
                &request.worker_id,
                request.tenant_id.as_ref(),
                request.queue_name.as_deref(),
                crate::worker_claim::ClaimRuntime {
                    capabilities,
                    request: authority,
                },
                request.limit,
            )
            .await;
        }
        match (request.queue_name.as_deref(), request.tenant_id.as_ref()) {
            (Some(queue), Some(tenant)) => {
                misc::claim_worker_tasks_from_queue_for_tenant(
                    self,
                    queue,
                    &request.handler_name,
                    &request.worker_id,
                    tenant,
                    request.limit,
                    authority,
                )
                .await
            }
            (Some(queue), None) => {
                misc::claim_worker_tasks_from_queue(
                    self,
                    queue,
                    &request.handler_name,
                    &request.worker_id,
                    request.limit,
                    authority,
                )
                .await
            }
            (None, Some(tenant)) => {
                workers::claim_for_tenant(
                    self,
                    &request.handler_name,
                    &request.worker_id,
                    tenant,
                    request.limit,
                    authority,
                )
                .await
            }
            (None, None) => {
                workers::claim(
                    self,
                    &request.handler_name,
                    &request.worker_id,
                    request.limit,
                    authority,
                )
                .await
            }
        }
    }
    async fn get_worker_delegation_context(
        &self,
        tenant: &TenantId,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<
        Option<orch8_types::delegation_definition::claim::DelegationClaimContext>,
        StorageError,
    > {
        use crate::delegation_claim::invalid;

        let store = self;

        let Ok(epoch) = i64::try_from(claim.claim_epoch) else {
            return Ok(None);
        };
        let row=sqlx::query("SELECT CASE WHEN length(CAST(d.record AS BLOB))<=16384 THEN d.record END AS record FROM worker_issued_delegation_contexts d JOIN worker_issued_claims c ON c.task_id=d.task_id AND c.claim_epoch=d.claim_epoch AND c.tenant_id=d.tenant_id AND c.worker_id=d.worker_id WHERE d.tenant_id=?1 AND d.task_id=?2 AND d.claim_epoch=?3 AND d.worker_id=?4")
        .bind(tenant.as_str()).bind(task_id.to_string()).bind(epoch).bind(&claim.worker_id).fetch_optional(&store.pool).await?;
        let Some(row) = row else { return Ok(None) };
        let context: DelegationClaimContext =
            serde_json::from_str(&row.get::<Option<String>, _>("record").ok_or_else(invalid)?)
                .map_err(|_| invalid())?;
        context.validate_scope(&DefinitionReadScope {
            tenant_id: tenant.clone(),
            task_id,
            worker_id: claim.worker_id.clone(),
            claim_epoch: claim.claim_epoch,
        })?;
        Ok(Some(context))
    }
    async fn get_worker_callback(
        &self,
        tenant: Option<&TenantId>,
        token: &str,
    ) -> Result<Option<crate::worker_callback::WorkerCallbackBinding>, StorageError> {
        use super::worker_callbacks::parse;

        let store = self;

        if !crate::worker_callback::valid_token(token) {
            return Ok(None);
        }
        let row = sqlx::query("SELECT * FROM worker_callback_tokens WHERE token=?1 AND (?2 IS NULL OR tenant_id=?2) AND julianday(expires_at)>julianday('now')")
        .bind(token).bind(tenant.map(TenantId::as_str)).fetch_optional(&store.pool).await?;
        row.as_ref().map(parse).transpose()
    }

    async fn get_worker_issued_claim(
        &self,
        tenant: Option<&TenantId>,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<Option<crate::worker_claim::WorkerIssuedClaim>, StorageError> {
        use crate::worker_claim::invalid;

        let store = self;

        let Ok(epoch) = i64::try_from(claim.claim_epoch) else {
            return Ok(None);
        };
        let row=sqlx::query("SELECT tenant_id,instance_id,worker_id,record FROM worker_issued_claims WHERE task_id=?1 AND claim_epoch=?2 AND (?3 IS NULL OR tenant_id=?3)")
        .bind(task_id.to_string()).bind(epoch).bind(tenant.map(TenantId::as_str)).fetch_optional(&store.pool).await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let value: WorkerIssuedClaim = serde_json::from_str(&row.get::<String, _>("record"))?;
        value.validate()?;
        if value.task_id != task_id
            || value.claim.claim_epoch != claim.claim_epoch
            || value.claim.worker_id != row.get::<String, _>("worker_id")
            || value.tenant_id.as_str() != row.get::<String, _>("tenant_id")
            || row.get::<String, _>("instance_id") != value.instance_id.to_string()
        {
            return Err(invalid());
        }
        Ok((value.claim == *claim).then_some(value))
    }

    #[tracing::instrument(name = "create", target = "orch8_storage::sqlite::workers", skip(self, t), fields(task_id = %t.id, handler = %t.handler_name))]
    async fn create_worker_task(&self, t: &WorkerTask) -> Result<(), StorageError> {
        use super::helpers::begin_immediate;
        use super::workers::insert_task;
        let storage = self;

        let mut tx = begin_immediate(&storage.pool).await?;
        let result = async {
            if let Some(id) = insert_task(&mut tx, t, false).await? {
                super::worker_invocations::capture(&mut tx, &id, None).await?;
            }
            Ok(())
        }
        .await;
        super::finish_transaction(tx, result).await
    }

    async fn prepare_worker_dispatch(
        &self,
        instance: &TaskInstance,
        block_id: &BlockId,
        selection: &crate::worker_invocation::WorkerDispatchSelection,
    ) -> Result<Option<crate::worker_invocation::WorkerDispatchFence>, StorageError> {
        use crate::worker_invocation::WorkerDispatchSelection;
        use crate::worker_invocation::preparation_fence;

        let store = self;

        let Some(claim) = instance.claimed_at else {
            return Ok(None);
        };
        let Some(run) = instance.context.runtime.run_id.as_deref() else {
            return Ok(None);
        };
        let node_id = match selection {
            WorkerDispatchSelection::Tree { node_id } => Some(node_id.to_string()),
            WorkerDispatchSelection::Flat { .. } => None,
        };
        let row = sqlx::query("SELECT node.activation_id, COALESCE(json_extract(parent.context,'$.runtime.dry_run'),0) AS dry_run, EXISTS(SELECT 1 FROM continuity_locations cl WHERE cl.tenant_id=parent.tenant_id AND cl.instance_id=parent.id) AS owner_history, (SELECT ce.record FROM continuity_executions ce WHERE ce.tenant_id=parent.tenant_id AND json_extract(ce.record,'$.current_instance_id')=parent.id) AS owner FROM task_instances parent LEFT JOIN execution_tree node ON node.id=?6 AND node.instance_id=parent.id AND node.block_id=?7 AND node.state IN ('pending','running','waiting') WHERE parent.id=?1 AND parent.tenant_id=?2 AND parent.sequence_id=?3 AND parent.state='running' AND parent.claimed_at=?4 AND json_extract(parent.context,'$.runtime.run_id')=?5 AND ((?6 IS NOT NULL AND node.id IS NOT NULL) OR (?6 IS NULL AND NOT EXISTS (SELECT 1 FROM execution_tree tree WHERE tree.instance_id=parent.id))) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=parent.id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=parent.id AND cut.state IN ('captured','sealed'))")
        .bind(instance.id.to_string()).bind(instance.tenant_id.as_str()).bind(instance.sequence_id.to_string()).bind(super::helpers::ts(claim)).bind(run).bind(node_id).bind(block_id.as_str()).fetch_optional(&store.pool).await?;
        let Some(row) = row else { return Ok(None) };
        if row.get::<bool, _>("dry_run") != instance.context.runtime.dry_run {
            return Ok(None);
        }
        let owner = row
            .get::<Option<String>, _>("owner")
            .map(|value| serde_json::from_str(&value))
            .transpose()?;
        let token = row
            .get::<Option<String>, _>("activation_id")
            .map(|value| {
                Uuid::parse_str(&value).map_err(|_| {
                    StorageError::Constraint("invalid node activation identity".into())
                })
            })
            .transpose()?;
        if owner.is_none() && row.get::<bool, _>("owner_history") {
            return Ok(None);
        }
        Ok(preparation_fence(
            instance, block_id, selection, token, owner,
        ))
    }

    async fn admit_worker_dispatch(
        &self,
        intent: &crate::worker_admission::WorkerDispatchIntent,
    ) -> Result<crate::worker_admission::WorkerDispatchPublication, StorageError> {
        use super::worker_admission::publish_on;

        let store = self;

        intent.validate_stored()?;
        let mut tx = super::helpers::begin_immediate(&store.pool).await?;
        match publish_on(&mut tx, intent).await {
            Ok(result @ Publication::Published { .. }) => {
                tx.commit().await?;
                Ok(result)
            }
            Ok(result) => {
                tx.rollback().await?;
                Ok(result)
            }
            Err(error) => {
                tx.rollback().await?;
                Err(error)
            }
        }
    }
    async fn list_worker_task_archive_page(
        &self,
        instance: &orch8_types::instance::TaskInstance,
        after: Option<uuid::Uuid>,
        limit: u32,
    ) -> Result<Vec<crate::restore::WorkerTaskArchive>, StorageError> {
        let store = self;

        if instance.state.is_terminal() {
            return Ok(Vec::new());
        }
        let mut conn = store.pool.acquire().await?;
        let rows = sqlx::query(
        "SELECT wt.*, EXISTS(SELECT 1 FROM delegation_publications dp WHERE dp.task_id=wt.id) AS relay
         FROM worker_tasks wt WHERE wt.instance_id=?1 AND wt.state IN ('pending','claimed')
         AND (?2 IS NULL OR wt.id>?2) ORDER BY wt.id LIMIT ?3",
    )
    .bind(instance.id.to_string())
    .bind(after.map(|id| id.to_string()))
    .bind(i64::from(limit.min(1000)))
    .fetch_all(&mut *conn)
    .await?;
        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            let task = super::helpers::row_to_worker_task(&row)?;
            if row.try_get::<bool, _>("relay")? || task.handler_name == "orch8.delegation" {
                return Err(StorageError::Unsupported(
                "instance backup cannot preserve delegation relay authority; use a full database backup for relay state".into(),
            ));
            }
            let invocation =
                super::worker_invocations::get_on(&mut conn, &instance.tenant_id, task.id).await?;
            let admission =
                super::worker_admission::get_on(&mut conn, &instance.tenant_id, task.id).await?;
            if let Some(WorkerInvocationTarget::Tree {
                node_id,
                activation_id,
            }) = invocation.as_ref().map(|binding| &binding.target)
            {
                let actual: Option<String> = sqlx::query_scalar(
                "SELECT activation_id FROM execution_tree WHERE id=?1 AND instance_id=?2 AND block_id=?3
                 AND state IN ('pending','running','waiting')",
            )
            .bind(node_id.to_string())
            .bind(instance.id.to_string())
            .bind(task.block_id.as_str())
            .fetch_optional(&mut *conn)
            .await?;
                if actual
                    .as_deref()
                    .and_then(|value| Uuid::parse_str(value).ok())
                    != Some(*activation_id)
                {
                    return Err(StorageError::Conflict(
                        "queued worker invocation refers to a stale execution activation".into(),
                    ));
                }
            }
            records.push(WorkerTaskArchive {
                task,
                awaiting_dispatch: row.try_get("awaiting_dispatch")?,
                invocation,
                admission,
            });
        }
        Ok(records)
    }

    async fn get_worker_dispatch_admission(
        &self,
        tenant_id: &TenantId,
        task_id: Uuid,
    ) -> Result<Option<crate::worker_admission::WorkerDispatchAdmission>, StorageError> {
        use super::worker_admission::get_on;

        let store = self;
        let tenant = tenant_id;

        let mut conn = store.pool.acquire().await?;
        get_on(&mut conn, tenant, task_id).await
    }
    async fn create_worker_task_bound(
        &self,
        task: &WorkerTask,
        fence: &crate::worker_invocation::WorkerDispatchFence,
    ) -> Result<Option<Uuid>, StorageError> {
        use super::worker_dispatch::publish;

        let store = self;

        fence.validate(task)?;
        let mut tx = super::helpers::begin_immediate(&store.pool).await?;
        match publish(&mut tx, task, fence).await {
            Ok(Some(id)) => {
                tx.commit().await?;
                Ok(Some(id))
            }
            Ok(None) => {
                tx.rollback().await?;
                Ok(None)
            }
            Err(error) => {
                let _ = tx.rollback().await;
                Err(error)
            }
        }
    }

    async fn get_worker_invocation(
        &self,
        tenant_id: &TenantId,
        task_id: Uuid,
    ) -> Result<Option<crate::worker_invocation::WorkerInvocation>, StorageError> {
        use super::worker_invocations::get_on;

        let store = self;
        let tenant = tenant_id;

        let mut conn = store.pool.acquire().await?;
        get_on(&mut conn, tenant, task_id).await
    }

    async fn get_worker_task(&self, task_id: Uuid) -> Result<Option<WorkerTask>, StorageError> {
        let storage = self;

        let row = sqlx::query("SELECT * FROM worker_tasks WHERE id=?1")
            .bind(task_id.to_string())
            .fetch_optional(&storage.pool)
            .await?;
        row.as_ref().map(row_to_worker_task).transpose()
    }

    async fn claim_worker_tasks(
        &self,
        handler_name: &str,
        worker_id: &str,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        workers::claim(self, handler_name, worker_id, limit, None)
            .await
            .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }

    async fn claim_worker_tasks_for_tenant(
        &self,
        handler_name: &str,
        worker_id: &str,
        tenant_id: &orch8_types::TenantId,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        workers::claim_for_tenant(self, handler_name, worker_id, tenant_id, limit, None)
            .await
            .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }

    async fn claim_worker_tasks_matching(
        &self,
        handler_name: &str,
        worker_id: &str,
        tenant_id: Option<&orch8_types::TenantId>,
        queue_name: Option<&str>,
        capabilities: &orch8_types::continuity::RuntimeCapabilities,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        workers::claim_matching(
            self,
            handler_name,
            worker_id,
            tenant_id,
            queue_name,
            crate::worker_claim::ClaimRuntime {
                capabilities,
                request: None,
            },
            limit,
        )
        .await
        .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }

    async fn get_worker_accepted_outcome(
        &self,
        tenant_id: Option<&TenantId>,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<Option<crate::worker_outcome::WorkerAcceptedOutcome>, StorageError> {
        let store = self;
        let tenant = tenant_id;

        let row=sqlx::query("SELECT tenant_id,instance_id,record FROM worker_accepted_outcomes WHERE task_id=?1 AND (?2 IS NULL OR tenant_id=?2)")
        .bind(task_id.to_string()).bind(tenant.map(TenantId::as_str)).fetch_optional(&store.pool).await?;
        let Some(row) = row else { return Ok(None) };
        let outcome = crate::worker_outcome::decode_record(serde_json::from_str(
            &row.get::<String, _>("record"),
        )?)?;
        outcome.validate(
            &TenantId::unchecked(row.get::<String, _>("tenant_id")),
            task_id,
            InstanceId::from_uuid(
                Uuid::parse_str(&row.get::<String, _>("instance_id"))
                    .map_err(|e| StorageError::Constraint(e.to_string()))?,
            ),
        )?;
        Ok((outcome.claim == *claim).then_some(outcome))
    }
    async fn claim_worker_outcome_recovery_page(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::worker_outcome::WorkerOutcomeRecovery>, StorageError> {
        use super::worker_outcome::recovery_page_on;

        let store = self;

        let mut tx = super::helpers::begin_immediate(&store.pool).await?;
        let result = recovery_page_on(&mut tx, limit).await;
        super::finish_transaction(tx, result).await
    }
    async fn apply_worker_outcome_integration(
        &self,
        integration: &crate::worker_outcome::WorkerOutcomeIntegration,
    ) -> Result<crate::worker_outcome::WorkerOutcomeApplication, StorageError> {
        use super::worker_outcome::apply_on;

        let store = self;

        let mut tx = super::helpers::begin_immediate(&store.pool).await?;
        let result = apply_on(&mut tx, integration).await;
        super::finish_transaction(tx, result).await
    }
    async fn accept_worker_completion(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        completion: &crate::worker_outcome::WorkerCompletion,
    ) -> Result<bool, StorageError> {
        workers::complete(self, task_id, claim, completion).await
    }

    #[tracing::instrument(name = "fail", target = "orch8_storage::sqlite::workers", skip(self), fields(%task_id, worker_id, retryable))]
    async fn fail_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        message: &str,
        retryable: bool,
    ) -> Result<bool, StorageError> {
        use super::helpers::ts;
        use super::workers::insert_attempt_events;
        use super::workers::transition_event;
        use super::workers::workflow_deadline_live;
        use chrono::Utc;
        use orch8_types::worker::WorkerAttemptEventKind;
        let storage = self;

        let mut tx = storage.pool.begin().await?;
        let result = sqlx::query(concat!("UPDATE worker_tasks SET state='failed', error_message=?3, error_retryable=?4, completed_at=?5 WHERE id=?1 AND worker_id=?2 AND state='claimed' AND claim_epoch=?6 AND ", workflow_deadline_live!()))
        .bind(task_id.to_string())
        .bind(&claim.worker_id)
        .bind(message)
        .bind(retryable as i32)
        .bind(ts(Utc::now()))
        .bind(crate::worker_claim::sql_counter(claim.claim_epoch)?)
        .execute(&mut *tx)
        .await
        ?;
        let changed = result.rows_affected() > 0;
        if changed {
            insert_attempt_events(
                &mut tx,
                &[transition_event(
                    task_id,
                    claim.claim_epoch,
                    Some(claim.worker_id.clone()),
                    WorkerAttemptEventKind::Failed,
                    Some(message.to_string()),
                )],
            )
            .await?;
        }
        tx.commit().await?;
        Ok(changed)
    }

    async fn heartbeat_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<bool, StorageError> {
        use super::helpers::ts;
        use super::workers::workflow_deadline_live;
        use chrono::Utc;
        let storage = self;

        let result = sqlx::query(
        concat!("UPDATE worker_tasks SET heartbeat_at=CASE WHEN heartbeat_timeout_secs IS NULL THEN ?4
             ELSE strftime('%Y-%m-%dT%H:%M:%f+00:00','now') END WHERE id=?1 AND worker_id=?2 AND claim_epoch=?3 AND state='claimed' AND ", workflow_deadline_live!()),
    )
    .bind(task_id.to_string())
    .bind(&claim.worker_id)
    .bind(crate::worker_claim::sql_counter(claim.claim_epoch)?)
    .bind(ts(Utc::now()))
    .execute(&storage.pool)
    .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn checkpoint_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        expected_seq: u64,
        checkpoint: &serde_json::Value,
    ) -> Result<Option<u64>, StorageError> {
        use super::helpers::ts;
        use super::workers::workflow_deadline_live;
        use chrono::Utc;
        use orch8_types::error::StorageError;
        let storage = self;

        let expected = i64::try_from(expected_seq)
            .map_err(|_| StorageError::Query("checkpoint sequence exceeds INTEGER".into()))?;
        let next = expected
            .checked_add(1)
            .ok_or_else(|| StorageError::Query("checkpoint sequence overflow".into()))?;
        let result = sqlx::query(
        concat!("UPDATE worker_tasks
         SET heartbeat_at=CASE WHEN heartbeat_timeout_secs IS NULL THEN ?5
           ELSE strftime('%Y-%m-%dT%H:%M:%f+00:00','now') END, resume_checkpoint=?6, checkpoint_seq=?7
         WHERE id=?1 AND worker_id=?2 AND claim_epoch=?3 AND state='claimed' AND checkpoint_seq=?4 AND ", workflow_deadline_live!()),
    )
    .bind(task_id.to_string())
    .bind(&claim.worker_id)
    .bind(crate::worker_claim::sql_counter(claim.claim_epoch)?)
    .bind(expected)
    .bind(ts(Utc::now()))
    .bind(serde_json::to_string(checkpoint)?)
    .bind(next)
    .execute(&storage.pool)
    .await?;
        Ok((result.rows_affected() == 1).then_some(next as u64))
    }

    async fn record_worker_task_attempt_event(
        &self,
        event: &WorkerTaskAttemptEvent,
    ) -> Result<(), StorageError> {
        use super::workers::insert_attempt_events;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        insert_attempt_events(&mut conn, std::slice::from_ref(event)).await
    }

    async fn list_worker_task_attempt_events(
        &self,
        task_id: Uuid,
        limit: u32,
    ) -> Result<Vec<WorkerTaskAttemptEvent>, StorageError> {
        type Row = (
            String,
            String,
            i64,
            Option<String>,
            String,
            Option<String>,
            String,
        );

        use std::str::FromStr;

        let storage = self;

        let rows: Vec<Row> = sqlx::query_as("SELECT id,task_id,claim_epoch,worker_id,event,reason,created_at FROM worker_task_attempt_events WHERE task_id=?1 ORDER BY created_at ASC,id ASC LIMIT ?2")
        .bind(task_id.to_string()).bind(i64::from(limit.min(1000))).fetch_all(&storage.pool).await?;
        rows.into_iter()
            .map(
                |(id, task_id, epoch, worker_id, event, reason, created_at)| {
                    Ok(WorkerTaskAttemptEvent {
                        id: Uuid::parse_str(&id).map_err(|e| StorageError::Query(e.to_string()))?,
                        task_id: Uuid::parse_str(&task_id)
                            .map_err(|e| StorageError::Query(e.to_string()))?,
                        claim_epoch: u64::try_from(epoch)
                            .map_err(|_| StorageError::Query("negative claim_epoch".into()))?,
                        worker_id,
                        event: WorkerAttemptEventKind::from_str(&event)
                            .map_err(StorageError::Query)?,
                        reason,
                        created_at: super::helpers::parse_ts(&created_at)?,
                    })
                },
            )
            .collect()
    }

    async fn delete_worker_task(&self, task_id: Uuid) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("DELETE FROM worker_tasks WHERE id=?1")
            .bind(task_id.to_string())
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn retry_worker_task(
        &self,
        old_task_id: Uuid,
        new_task: &WorkerTask,
        node_id: Option<ExecutionNodeId>,
        instance_id: InstanceId,
        fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let mut tx = helpers::begin_immediate(&self.pool).await?;
        let result = async {
        let block: Option<String> =
            sqlx::query_scalar("SELECT block_id FROM worker_tasks WHERE id=?1 AND instance_id=?2")
                .bind(old_task_id.to_string())
                .bind(instance_id.to_string())
                .fetch_optional(&mut *tx)
                .await?;
        if new_task.instance_id != instance_id
            || block.as_deref() != Some(new_task.block_id.as_str())
        {
            return Err(StorageError::Conflict(
                "retry targets do not match the original worker dispatch".into(),
            ));
        }
        if let Some(nid) = node_id {
            let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM execution_tree WHERE id=?1 AND instance_id=?2 AND block_id=?3)")
                .bind(nid.to_string()).bind(instance_id.to_string()).bind(new_task.block_id.as_str())
                .fetch_one(&mut *tx).await?;
            if !valid {
                return Err(StorageError::Conflict(
                    "retry node does not match the original worker dispatch".into(),
                ));
            }
        }

        let Some(source) = worker_invocations::source_on(&mut tx, &old_task_id.to_string()).await?
        else {
            return Err(StorageError::Conflict(
                "retry source invocation changed or is unknown".into(),
            ));
        };
        if !source.accepts_node(node_id) {
            return Err(StorageError::Conflict(
                "retry node differs from original invocation".into(),
            ));
        }
        source.validate_retry_task(new_task)?;

        sqlx::query("DELETE FROM worker_tasks WHERE id = ?1")
            .bind(old_task_id.to_string())
            .execute(&mut *tx)
            .await?;

        worker_invocations::reserve_retry_on(&mut tx, &source, new_task, node_id).await?;

        sqlx::query("UPDATE task_instances SET state = 'scheduled', next_fire_at = ?2, updated_at = ?3 WHERE id = ?1")
            .bind(instance_id.into_uuid().to_string())
            .bind(fire_at.to_rfc3339())
            .bind(chrono::Utc::now().to_rfc3339())
            .execute(&mut *tx)
            .await?;
        Ok(())
    }.await;
        finish_transaction(tx, result).await
    }

    async fn reap_stale_worker_tasks(
        &self,
        stale_threshold: Duration,
    ) -> Result<u64, StorageError> {
        use super::workers::insert_attempt_events;
        use super::workers::transition_event;

        let storage = self;

        let cutoff = Utc::now()
            - chrono::Duration::from_std(stale_threshold)
                .unwrap_or_else(|_| chrono::Duration::seconds(300));
        let mut conn = begin_immediate(&storage.pool).await?;
        let rows: Vec<(String, i64, Option<String>)> = sqlx::query_as(
        "SELECT id,claim_epoch,worker_id FROM worker_tasks WHERE state='claimed' AND heartbeat_timeout_secs IS NULL AND NOT wait_for_callback \
         AND (COALESCE(heartbeat_at, claimed_at) IS NULL \
              OR (lease_secs IS NULL AND COALESCE(heartbeat_at, claimed_at) < ?1) \
              OR (lease_secs IS NOT NULL \
                  AND julianday(COALESCE(heartbeat_at, claimed_at)) + lease_secs / 86400.0 < julianday(?2))) \
         AND NOT EXISTS (SELECT 1 FROM effect_receipts er \
                         WHERE er.id = worker_tasks.effect_id AND er.state IN ('dispatched','unknown'))",
    )
    .bind(ts(cutoff))
    .bind(ts(Utc::now()))
    .fetch_all(&mut *conn)
    .await?;
        if !rows.is_empty() {
            let mut update = sqlx::QueryBuilder::new(
                "UPDATE worker_tasks SET state='pending',worker_id=NULL,claimed_at=NULL,heartbeat_at=NULL,lease_secs=NULL,claimed_runtime_kind=NULL WHERE id IN (",
            );
            let mut ids = update.separated(",");
            for (id, _, _) in &rows {
                ids.push_bind(id);
            }
            ids.push_unseparated(")");
            update.build().execute(&mut *conn).await?;
        }
        let events: Vec<_> = rows
            .iter()
            .filter_map(|(id, epoch, worker)| {
                Some(transition_event(
                    Uuid::parse_str(id).ok()?,
                    u64::try_from(*epoch).ok()?,
                    worker.clone(),
                    WorkerAttemptEventKind::Reclaimed,
                    Some("heartbeat lease expired".into()),
                ))
            })
            .collect();
        insert_attempt_events(&mut conn, &events).await?;
        conn.commit().await?;
        Ok(rows.len() as u64)
    }

    async fn expire_timed_out_worker_tasks(&self) -> Result<u64, StorageError> {
        use super::workers::insert_attempt_events;
        use super::workers::transition_event;

        let storage = self;

        let now = ts(Utc::now());
        let mut tx = storage.pool.begin().await?;
        let rows: Vec<(String, i64, Option<String>)> = sqlx::query_as(
            "UPDATE worker_tasks
         SET state='failed',
             error_message='task timed out (timeout_ms exceeded)',
             error_retryable=0,
             completed_at=?1
         WHERE state IN ('pending','claimed')
           AND timeout_ms IS NOT NULL
           AND datetime(created_at, '+' || (timeout_ms / 1000.0) || ' seconds') < datetime(?1)
         RETURNING id,claim_epoch,worker_id",
        )
        .bind(&now)
        .fetch_all(&mut *tx)
        .await?;
        let events: Vec<_> = rows
            .iter()
            .filter_map(|(id, epoch, worker)| {
                Some(transition_event(
                    Uuid::parse_str(id).ok()?,
                    u64::try_from(*epoch).ok()?,
                    worker.clone(),
                    WorkerAttemptEventKind::TimedOut,
                    Some("timeout_ms exceeded".into()),
                ))
            })
            .collect();
        insert_attempt_events(&mut tx, &events).await?;
        tx.commit().await?;
        Ok(rows.len() as u64)
    }

    async fn list_expired_worker_leases(
        &self,
        default_lease: Duration,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        let storage = self;

        let now = Utc::now();
        let cutoff = now
            - chrono::Duration::from_std(default_lease)
                .unwrap_or_else(|_| chrono::Duration::seconds(300));
        let rows = sqlx::query(
        "SELECT * FROM worker_tasks WHERE state='claimed' AND heartbeat_timeout_secs IS NULL AND NOT wait_for_callback \
         AND (COALESCE(heartbeat_at, claimed_at) IS NULL \
              OR (lease_secs IS NULL AND COALESCE(heartbeat_at, claimed_at) < ?1) \
              OR (lease_secs IS NOT NULL \
                  AND julianday(COALESCE(heartbeat_at, claimed_at)) + lease_secs / 86400.0 < julianday(?2))) \
         ORDER BY COALESCE(heartbeat_at, claimed_at) ASC LIMIT ?3",
    )
    .bind(ts(cutoff))
    .bind(ts(now))
    .bind(i64::from(limit.min(1_000)))
    .fetch_all(&storage.pool)
    .await?;
        rows.iter().map(row_to_worker_task).collect()
    }

    async fn list_timed_out_worker_tasks(
        &self,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        use super::helpers::row_to_worker_task;
        use super::workers::workflow_deadline_live;
        let storage = self;

        let rows = sqlx::query(
        concat!("SELECT * FROM worker_tasks WHERE state IN ('pending','claimed') AND (
            (timeout_ms IS NOT NULL AND julianday(created_at) + timeout_ms / 86400000.0 <= julianday('now'))
            OR (state='claimed' AND heartbeat_timeout_secs IS NOT NULL AND NOT ", workflow_deadline_live!(), "))
         ORDER BY created_at ASC LIMIT ?1"),
    )
    .bind(i64::from(limit.min(1_000)))
    .fetch_all(&storage.pool)
    .await?;
        rows.iter().map(row_to_worker_task).collect()
    }

    async fn list_stranded_worker_dispatches(
        &self,
        created_before: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        let storage = self;

        let rows = sqlx::query(
            "SELECT * FROM worker_tasks WHERE state='pending' AND awaiting_dispatch=1 \
         AND julianday(created_at) < julianday(?1) ORDER BY created_at ASC LIMIT ?2",
        )
        .bind(ts(created_before))
        .bind(i64::from(limit.min(1_000)))
        .fetch_all(&storage.pool)
        .await?;
        rows.iter().map(row_to_worker_task).collect()
    }

    async fn finalize_stranded_worker_dispatch(
        &self,
        task_id: Uuid,
        attempt: u16,
        effect: Option<&crate::worker_invocation::WorkerDispatchEffect>,
        continuity_epoch: Option<u64>,
    ) -> Result<bool, StorageError> {
        let storage = self;

        let effect_id = effect.map(|proof| proof.effect_id);
        let mut tx = begin_immediate(&storage.pool).await?;
        let result=async {
        let held:Option<(String,Option<String>)>=sqlx::query_as("SELECT instance_id,effect_id FROM worker_tasks WHERE id=?1 AND attempt=?2 AND state='pending' AND awaiting_dispatch=1")
            .bind(task_id.to_string()).bind(i64::from(attempt)).fetch_optional(&mut *tx).await?;
        let Some((instance,existing))=held else {return Ok(false)};
        if existing.is_some() && existing != effect_id.map(|id|id.to_string()) {return Ok(false)}
        let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM task_instances WHERE id=?1 AND state='waiting')")
            .bind(&instance).fetch_one(&mut *tx).await?;
        if !waiting {return Ok(false)}
        let Some(source)=super::worker_invocations::recovery_source_on(&mut tx,&task_id.to_string(),effect,continuity_epoch).await? else {return Ok(false)};
        let epoch=source.continuity_epoch.map(i64::try_from).transpose().map_err(|_|StorageError::Constraint("worker epoch out of range".into()))?;
        let affected=sqlx::query("UPDATE worker_tasks SET effect_id=COALESCE(effect_id,?2),continuity_epoch=COALESCE(continuity_epoch,?3),awaiting_dispatch=0 WHERE id=?1 AND state='pending' AND awaiting_dispatch=1")
            .bind(task_id.to_string()).bind(effect_id.map(|id|id.to_string())).bind(epoch).execute(&mut *tx).await?.rows_affected();
        Ok(affected==1)
    }.await;
        super::finish_transaction(tx, result).await
    }

    async fn resolve_worker_task_with_evidence(
        &self,
        resolution: &orch8_types::worker::WorkerTaskResolution,
        evidence: &crate::worker_resolution::WorkerResolutionEvidence,
    ) -> Result<bool, StorageError> {
        workers::resolve(self, resolution, evidence).await
    }
    async fn get_worker_resolution_outcome_by_id(
        &self,
        tenant: &TenantId,
        id: Uuid,
    ) -> Result<Option<crate::worker_resolution::WorkerResolutionOutcome>, StorageError> {
        use super::worker_resolution::get_by_id_on;

        let store = self;

        let mut conn = store.pool.acquire().await?;
        get_by_id_on(&mut conn, tenant, id).await
    }
    async fn claim_worker_resolution_recovery_page(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::worker_resolution_application::WorkerResolutionRecovery>, StorageError>
    {
        use super::worker_resolution_application::recovery_page_on;

        let store = self;

        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut tx = super::helpers::begin_immediate(&store.pool).await?;
        let result = recovery_page_on(&mut tx, limit).await;
        super::finish_transaction(tx, result).await
    }
    async fn apply_worker_resolution_integration(
        &self,
        plan: &crate::worker_resolution_application::WorkerResolutionIntegration,
    ) -> Result<crate::worker_resolution_application::WorkerResolutionApplication, StorageError>
    {
        use super::worker_resolution_application::apply_on;

        let store = self;

        plan.validate()?;
        let mut tx = super::helpers::begin_immediate(&store.pool).await?;
        let result = apply_on(&mut tx, plan).await;
        super::finish_transaction(tx, result).await
    }
    async fn get_worker_resolution_outcome(
        &self,
        tenant_id: Option<&TenantId>,
        task_id: Uuid,
        claim: Option<&WorkerClaim>,
    ) -> Result<Option<crate::worker_resolution::WorkerResolutionOutcome>, StorageError> {
        use super::worker_resolution::decode_row;

        let store = self;
        let tenant = tenant_id;

        let Ok(epoch) = claim.map(|c| i64::try_from(c.claim_epoch)).transpose() else {
            return Ok(None);
        };
        let row=sqlx::query("SELECT id,task_id,tenant_id,instance_id,claim_epoch,worker_id,kind,record FROM worker_resolution_outcomes WHERE task_id=?1 AND (?2 IS NULL OR tenant_id=?2) AND (?3 IS NULL OR (claim_epoch=?3 AND worker_id=?4)) ORDER BY created_at DESC,id DESC LIMIT 1")
        .bind(task_id.to_string()).bind(tenant.map(TenantId::as_str)).bind(epoch).bind(claim.map(|c|c.worker_id.as_str()))
        .fetch_optional(&store.pool).await?;
        row.as_ref().map(decode_row).transpose()
    }

    async fn cancel_worker_tasks_for_block(
        &self,
        instance_id: Uuid,
        block_id: &str,
    ) -> Result<u64, StorageError> {
        use super::workers::insert_attempt_events;
        use super::workers::transition_event;

        let storage = self;

        // Delete all rows for (instance_id, block_id) regardless of state.
        // Mirrors postgres::workers::cancel_for_block — iteration reset in
        // ForEach/Loop must remove `completed` rows so the next iteration's
        // INSERT isn't dropped by UNIQUE(instance_id, block_id).
        let mut tx = storage.pool.begin().await?;
        let rows: Vec<(String, i64, Option<String>)> = sqlx::query_as("DELETE FROM worker_tasks WHERE instance_id=?1 AND block_id=?2 RETURNING id,claim_epoch,worker_id")
        .bind(instance_id.to_string())
        .bind(block_id)
        .fetch_all(&mut *tx)
        .await?;
        let events: Vec<_> = rows
            .iter()
            .filter_map(|(id, epoch, worker)| {
                Some(transition_event(
                    Uuid::parse_str(id).ok()?,
                    u64::try_from(*epoch).ok()?,
                    worker.clone(),
                    WorkerAttemptEventKind::Cancelled,
                    Some("workflow branch cancelled or reset".into()),
                ))
            })
            .collect();
        insert_attempt_events(&mut tx, &events).await?;
        tx.commit().await?;
        Ok(rows.len() as u64)
    }

    async fn cancel_worker_tasks_for_blocks_claimed(
        &self,
        instance_id: InstanceId,
        block_ids: &[String],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        use super::claimed_writes::begin;

        let store = self;

        let Some(mut tx) = begin(store, instance_id, claim_token).await? else {
            return Ok(None);
        };
        let changed =
            super::workers::cancel_for_blocks_on(&mut tx, instance_id.into_uuid(), block_ids)
                .await?;
        tx.commit().await?;
        Ok(Some(changed))
    }

    async fn cancel_worker_tasks_for_blocks(
        &self,
        instance_id: Uuid,
        block_ids: &[String],
    ) -> Result<u64, StorageError> {
        use super::workers::cancel_for_blocks_on;

        let storage = self;

        if block_ids.is_empty() {
            return Ok(0);
        }
        let mut tx = storage.pool.begin().await?;
        let changed = cancel_for_blocks_on(&mut tx, instance_id, block_ids).await?;
        tx.commit().await?;
        Ok(changed)
    }

    async fn held_worker_tasks_with_transport(
        &self,
        request: &crate::worker_claim::WorkerReconnectRequest,
        protocol: Option<
            &orch8_types::delegation_definition::protocol::DelegationProtocolCapabilities,
        >,
    ) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
        worker_claim::reconnect(self, request, protocol).await
    }

    async fn held_worker_tasks_for_reporter(
        &self,
        request: &crate::worker_claim::WorkerReconnectRequest,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        Ok(worker_claim::reconnect(self, request, None)
            .await?
            .into_tasks())
    }

    async fn list_worker_tasks(
        &self,
        filter: &orch8_types::worker_filter::WorkerTaskFilter,
        pagination: &orch8_types::filter::Pagination,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        let storage = self;

        let mut qb = sqlx::QueryBuilder::new("SELECT * FROM worker_tasks WHERE 1=1");
        if let Some(ref tid) = filter.tenant_id {
            qb.push(" AND instance_id IN (SELECT id FROM task_instances WHERE tenant_id=");
            qb.push_bind(tid.as_str());
            qb.push(")");
        }
        if let Some(ref states) = filter.states
            && !states.is_empty()
        {
            qb.push(" AND state IN (");
            let mut separated = qb.separated(",");
            for state in states {
                separated.push_bind(state.to_string());
            }
            separated.push_unseparated(")");
        }
        if let Some(ref handler) = filter.handler_name {
            qb.push(" AND handler_name=");
            qb.push_bind(handler);
        }
        if let Some(ref wid) = filter.worker_id {
            qb.push(" AND worker_id=");
            qb.push_bind(wid);
        }
        if let Some(ref queue) = filter.queue_name {
            qb.push(" AND queue_name=");
            qb.push_bind(queue);
        }
        if filter.default_queue {
            qb.push(" AND queue_name IS NULL");
        }
        if let Some(instance_id) = filter.instance_id {
            qb.push(" AND instance_id=");
            qb.push_bind(instance_id.into_uuid().to_string());
        }
        if pagination.sort_ascending {
            qb.push(" ORDER BY created_at ASC, id ASC");
        } else {
            qb.push(" ORDER BY created_at DESC, id DESC");
        }

        let limit = i64::from(pagination.limit.min(1001));
        let offset = i64::try_from(pagination.offset).unwrap_or(i64::MAX);

        qb.push(" LIMIT ");
        qb.push_bind(limit);
        qb.push(" OFFSET ");
        qb.push_bind(offset);

        let rows = qb.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_worker_task).collect()
    }

    async fn worker_task_stats(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        window_secs: Option<u32>,
    ) -> Result<orch8_types::worker_filter::WorkerTaskStats, StorageError> {
        let storage = self;

        let mut cqb = sqlx::QueryBuilder::new(
            "SELECT state, handler_name, COUNT(*) as cnt FROM worker_tasks WHERE 1=1",
        );
        if let Some(tid) = tenant_id {
            cqb.push(" AND instance_id IN (SELECT id FROM task_instances WHERE tenant_id=");
            cqb.push_bind(tid.as_str());
            cqb.push(")");
        }
        if let Some(secs) = window_secs {
            // Terminal rows only count inside the window; live gauges always count.
            let cutoff = ts(Utc::now() - chrono::Duration::seconds(i64::from(secs)));
            cqb.push(" AND (state NOT IN ('completed', 'failed') OR completed_at >= ");
            cqb.push_bind(cutoff);
            cqb.push(")");
        }
        cqb.push(" GROUP BY state, handler_name");

        let counts = cqb
            .build_query_as::<(String, String, i64)>()
            .fetch_all(&storage.pool)
            .await?;

        let mut by_state = HashMap::<String, u64>::new();
        let mut by_handler = HashMap::<String, HashMap<String, u64>>::new();
        for (state, handler, cnt) in counts {
            #[allow(clippy::cast_sign_loss)]
            let cnt = cnt.max(0) as u64;
            *by_state.entry(state.clone()).or_default() += cnt;
            *by_handler
                .entry(handler)
                .or_default()
                .entry(state)
                .or_default() += cnt;
        }

        let mut wqb = sqlx::QueryBuilder::new(
            "SELECT DISTINCT worker_id FROM worker_tasks WHERE state = 'claimed' AND worker_id IS NOT NULL",
        );
        if let Some(tid) = tenant_id {
            wqb.push(" AND instance_id IN (SELECT id FROM task_instances WHERE tenant_id=");
            wqb.push_bind(tid.as_str());
            wqb.push(")");
        }

        let workers = wqb
            .build_query_as::<(String,)>()
            .fetch_all(&storage.pool)
            .await?;

        let active_workers = workers.into_iter().map(|(w,)| w).collect();

        Ok(orch8_types::worker_filter::WorkerTaskStats {
            by_state,
            by_handler,
            active_workers,
        })
    }

    async fn pending_worker_task_depth(
        &self,
        limit: u32,
    ) -> Result<Vec<orch8_types::placement::QueueDepthRow>, StorageError> {
        let storage = self;

        let rows = sqlx::query(
            "SELECT ti.tenant_id AS tenant_id, wt.handler_name AS handler_name, \
                wt.requirements AS requirements, ti.priority AS priority, COUNT(*) AS n \
         FROM worker_tasks wt JOIN task_instances ti ON ti.id = wt.instance_id \
         WHERE wt.state = 'pending' AND wt.awaiting_dispatch = 0 \
           AND ti.state NOT IN ('completed', 'failed', 'cancelled') \
         GROUP BY ti.tenant_id, wt.handler_name, wt.requirements, ti.priority \
         ORDER BY n DESC LIMIT ?1",
        )
        .bind(i64::from(limit))
        .fetch_all(&storage.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(QueueDepthRow {
                    tenant_id: row.get("tenant_id"),
                    handler_name: row.get("handler_name"),
                    requirements: serde_json::from_str(row.get::<&str, _>("requirements"))
                        .map_err(StorageError::Serialization)?,
                    priority: i16::try_from(row.get::<i64, _>("priority"))
                        .ok()
                        .and_then(|value| Priority::try_from(value).ok())
                        .unwrap_or_default(),
                    count: u64::try_from(row.get::<i64, _>("n")).unwrap_or(0),
                })
            })
            .collect()
    }

    // === Task Queue Routing ===

    async fn claim_worker_tasks_from_queue(
        &self,
        queue_name: &str,
        handler_name: &str,
        worker_id: &str,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        misc::claim_worker_tasks_from_queue(self, queue_name, handler_name, worker_id, limit, None)
            .await
            .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }

    async fn claim_worker_tasks_from_queue_for_tenant(
        &self,
        queue_name: &str,
        handler_name: &str,
        worker_id: &str,
        tenant_id: &orch8_types::TenantId,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        misc::claim_worker_tasks_from_queue_for_tenant(
            self,
            queue_name,
            handler_name,
            worker_id,
            tenant_id,
            limit,
            None,
        )
        .await
        .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }

    async fn record_worker_observation(
        &self,
        observation: &crate::worker_inventory::WorkerObservation<'_>,
    ) -> Result<(), StorageError> {
        use chrono::Utc;
        use orch8_types::error::StorageError;
        let pool = &self.pool;

        if observation.handlers.is_empty() {
            return Ok(());
        }
        let tenant = observation
            .tenant
            .map_or("", orch8_types::ids::TenantId::as_str);
        let (transport, session) = observation.transport.key();
        let runtime_id = observation.runtime_id.map(|id| id.to_string());
        let shared_runtime = observation
            .shared_runtime
            .map(serde_json::to_string)
            .transpose()
            .map_err(StorageError::Serialization)?;
        let now = super::helpers::ts(Utc::now());
        let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "INSERT INTO worker_route_observations
         (tenant_id, handler_name, worker_id, queue_name, version, last_seen_at,
          available_poll_slots, transport, all_queues, runtime_id, shared_runtime,
          session_id, draining) ",
        );
        query.push_values(observation.handlers.iter(), |mut row, handler| {
            row.push_bind(tenant)
                .push_bind(handler)
                .push_bind(observation.worker_id)
                .push_bind(observation.queue_name.unwrap_or_default())
                .push_bind(observation.version)
                .push_bind(&now)
                .push_bind(
                    observation
                        .available_poll_slots
                        .and_then(|slots| i32::try_from(slots).ok()),
                )
                .push_bind(transport)
                .push_bind(observation.all_queues)
                .push_bind(&runtime_id)
                .push_bind(&shared_runtime)
                .push_bind(&session)
                .push_bind(observation.draining);
        });
        query.push(
        " ON CONFLICT(tenant_id, handler_name, worker_id, queue_name, all_queues, transport, session_id)
          DO UPDATE SET version=excluded.version, last_seen_at=excluded.last_seen_at,
              available_poll_slots=excluded.available_poll_slots, runtime_id=excluded.runtime_id,
              shared_runtime=excluded.shared_runtime, draining=excluded.draining
          WHERE excluded.last_seen_at >= worker_route_observations.last_seen_at",
    );
        query.build().execute(pool).await?;
        Ok(())
    }

    async fn close_worker_observation(&self, session_id: Uuid) -> Result<(), StorageError> {
        let pool = &self.pool;

        sqlx::query("DELETE FROM worker_route_observations WHERE session_id=?1 AND session_id<>''")
            .bind(session_id.to_string())
            .execute(pool)
            .await?;
        Ok(())
    }

    async fn worker_route_observations(
        &self,
        route: &crate::worker_inventory::WorkerRoute<'_>,
    ) -> Result<Vec<crate::worker_inventory::RouteObservation>, StorageError> {
        type Row = (
            String,
            bool,
            Option<String>,
            Option<i32>,
            Option<String>,
            bool,
            bool,
        );

        use crate::worker_inventory::RouteObservation;
        use orch8_types::error::StorageError;
        let pool = &self.pool;

        // Limit observations before looking up capabilities. The route indexes
        // scope both live observations and rows produced by previous binaries.
        let rows: Vec<Row> = sqlx::query_as(
            "WITH recent AS (
             SELECT tenant_id, worker_id, version, available_poll_slots, last_seen_at,
                    CASE WHEN all_queues THEN 1 ELSE 0 END AS wildcard,
                    transport, session_id, runtime_id, shared_runtime, draining
             FROM worker_route_observations
             WHERE tenant_id IN ('', ?1) AND handler_name=?2 AND last_seen_at>=?4
               AND ((all_queues=0 AND queue_name=?3) OR (all_queues=1 AND queue_name=''))
             UNION ALL
             SELECT COALESCE(tenant_id, ''), worker_id, version, available_poll_slots,
                    last_seen_at, 0, 'legacy', '', worker_id, NULL, 0
             FROM worker_registrations
             WHERE COALESCE(tenant_id, '') IN ('', ?1) AND handler_name=?2
               AND COALESCE(queue_name, '')=?3 AND last_seen_at>=?4
             ORDER BY last_seen_at DESC, tenant_id, worker_id, wildcard, transport, session_id
             LIMIT ?5
         )
         SELECT recent.worker_id, recent.tenant_id='', recent.version, recent.available_poll_slots,
                COALESCE(recent.shared_runtime, runtime.record), recent.draining,
                recent.transport='http' AND recent.runtime_id IS NOT NULL
                    AND recent.shared_runtime IS NULL AND runtime.runtime_id IS NULL
         FROM recent
         LEFT JOIN runtime_capabilities runtime
           ON runtime.tenant_id=recent.tenant_id AND runtime.runtime_id=recent.runtime_id
           AND runtime.expires_at>?6 AND recent.tenant_id<>''
         ORDER BY recent.last_seen_at DESC, recent.tenant_id, recent.worker_id,
                  recent.wildcard, recent.transport, recent.session_id",
        )
        .bind(route.tenant.as_str())
        .bind(route.handler)
        .bind(route.queue.unwrap_or_default())
        .bind(super::helpers::ts(route.seen_since))
        .bind(i64::from(route.limit))
        .bind(super::helpers::ts(route.now))
        .fetch_all(pool)
        .await?;
        rows.into_iter()
            .map(
                |(worker_id, shared, version, slots, runtime, draining, capability_unavailable)| {
                    Ok(RouteObservation {
                        worker_id,
                        shared,
                        version,
                        available_poll_slots: slots.and_then(|slots| u32::try_from(slots).ok()),
                        runtime: runtime
                            .map(|value| serde_json::from_str(&value))
                            .transpose()
                            .map_err(StorageError::Serialization)?,
                        draining,
                        capability_unavailable,
                    })
                },
            )
            .collect()
    }

    async fn upsert_worker_registration(
        &self,
        registration: &orch8_types::worker::WorkerRegistration,
    ) -> Result<(), StorageError> {
        let storage = self;
        let reg = registration;

        sqlx::query(
        "INSERT INTO worker_registrations (worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots)
         VALUES (?1,?2,?3,?4,?5,?6,?7)
         ON CONFLICT(worker_id, handler_name) DO UPDATE
         SET queue_name = excluded.queue_name,
             version = excluded.version,
             tenant_id = excluded.tenant_id,
             last_seen_at = excluded.last_seen_at,
             available_poll_slots = excluded.available_poll_slots
         WHERE COALESCE(worker_registrations.tenant_id, '') =
               COALESCE(excluded.tenant_id, '')",
    )
    .bind(&reg.worker_id)
    .bind(&reg.handler_name)
    .bind(&reg.queue_name)
    .bind(&reg.version)
    .bind(&reg.tenant_id)
    .bind(ts(reg.last_seen_at))
    .bind(reg.available_poll_slots.and_then(|slots| i32::try_from(slots).ok()))
    .execute(&storage.pool)
    .await?;
        Ok(())
    }

    async fn list_worker_registrations(
        &self,
        seen_within_secs: Option<i64>,
    ) -> Result<Vec<orch8_types::worker::WorkerRegistration>, StorageError> {
        type Row = (
            String,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
            Option<i32>,
        );

        let storage = self;

        let rows: Vec<Row> = if let Some(secs) = seen_within_secs {
            let cutoff = ts(Utc::now() - chrono::Duration::seconds(secs));
            sqlx::query_as(
            "SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
             FROM (
                SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
                FROM worker_registrations
                UNION ALL
                SELECT worker_id, handler_name, NULLIF(queue_name, ''), version, NULLIF(tenant_id, ''), last_seen_at, available_poll_slots
                FROM worker_route_observations
             ) AS registrations
             WHERE last_seen_at >= ?1
             ORDER BY last_seen_at DESC",
        )
        .bind(cutoff)
        .fetch_all(&storage.pool)
        .await?
        } else {
            sqlx::query_as(
            "SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
             FROM (
                SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
                FROM worker_registrations
                UNION ALL
                SELECT worker_id, handler_name, NULLIF(queue_name, ''), version, NULLIF(tenant_id, ''), last_seen_at, available_poll_slots
                FROM worker_route_observations
             ) AS registrations
             ORDER BY last_seen_at DESC",
        )
        .fetch_all(&storage.pool)
        .await?
        };
        rows.into_iter()
            .map(
                |(
                    worker_id,
                    handler_name,
                    queue_name,
                    version,
                    tenant_id,
                    last_seen_at,
                    available_poll_slots,
                )| {
                    Ok(orch8_types::worker::WorkerRegistration {
                        worker_id,
                        handler_name,
                        queue_name,
                        version,
                        tenant_id,
                        last_seen_at: super::helpers::parse_ts(&last_seen_at)?,
                        available_poll_slots: available_poll_slots
                            .and_then(|slots| u32::try_from(slots).ok()),
                    })
                },
            )
            .collect()
    }

    async fn claimed_task_counts_by_worker(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<(String, i64)>, StorageError> {
        let storage = self;

        let rows: Vec<(String, i64)> = if let Some(tenant_id) = tenant_id {
            sqlx::query_as(
                "SELECT wt.worker_id, COUNT(*)
             FROM worker_tasks wt
             JOIN task_instances ti ON ti.id = wt.instance_id
             WHERE wt.state = 'claimed' AND wt.worker_id IS NOT NULL
               AND ti.tenant_id = ?1
             GROUP BY wt.worker_id",
            )
            .bind(tenant_id.as_str())
            .fetch_all(&storage.pool)
            .await?
        } else {
            sqlx::query_as(
                "SELECT worker_id, COUNT(*) FROM worker_tasks
             WHERE state = 'claimed' AND worker_id IS NOT NULL
             GROUP BY worker_id",
            )
            .fetch_all(&storage.pool)
            .await?
        };
        Ok(rows)
    }

    async fn park_webhook(
        &self,
        entry: &orch8_types::webhook_outbox::WebhookOutboxEntry,
    ) -> Result<(), StorageError> {
        use super::webhook_outbox::bind_entry;
        use super::webhook_outbox::insert_query;

        let storage = self;

        let payload = serde_json::to_string(&entry.payload)?;
        bind_entry(insert_query(), entry, &payload)
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn list_webhook_outbox(
        &self,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        use super::webhook_outbox::row_to_entry;

        let storage = self;

        let rows = sqlx::query(
        "SELECT id, url, event_type, instance_id, payload, attempts, last_error, created_at, delivery_id, status, next_attempt_at, claimed_at \
         FROM webhook_outbox WHERE status = 'parked' ORDER BY created_at DESC LIMIT ?1",
    )
    .bind(i64::from(limit))
    .fetch_all(&storage.pool)
    .await?;
        rows.iter().map(row_to_entry).collect()
    }

    async fn get_webhook_outbox(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        use super::webhook_outbox::row_to_entry;

        let storage = self;

        let row = sqlx::query(
        "SELECT id, url, event_type, instance_id, payload, attempts, last_error, created_at, delivery_id, status, next_attempt_at, claimed_at \
         FROM webhook_outbox WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_optional(&storage.pool)
    .await?;
        row.as_ref().map(row_to_entry).transpose()
    }

    async fn parked_webhook_inventory_page(
        &self,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::ParkedWebhookSummary>, StorageError> {
        let store = self;

        let rows = sqlx::query(
            "SELECT id, url, event_type, instance_id, attempts, created_at, delivery_id
         FROM webhook_outbox WHERE status = 'parked' AND id >= COALESCE(?1, '')
           AND (?1 IS NULL OR id <> ?1) ORDER BY id LIMIT ?2",
        )
        .bind(after.map(|id| id.to_string()))
        .bind(i64::from(limit))
        .fetch_all(&store.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(ParkedWebhookSummary {
                    id: Uuid::parse_str(row.get::<&str, _>("id"))
                        .map_err(|error| StorageError::Query(error.to_string()))?,
                    instance_id: row
                        .get::<Option<&str>, _>("instance_id")
                        .and_then(|value| Uuid::parse_str(value).ok()),
                    delivery_id: row
                        .get::<Option<&str>, _>("delivery_id")
                        .and_then(|value| Uuid::parse_str(value).ok()),
                    created_at: parse_ts(row.get::<&str, _>("created_at"))?,
                    url: row.get("url"),
                    event_type: row.get("event_type"),
                    attempts: row.get("attempts"),
                })
            })
            .collect()
    }

    async fn list_parked_webhooks_for_delivery(
        &self,
        delivery_id: Uuid,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        use super::webhook_outbox::row_to_entry;

        let store = self;

        let rows = sqlx::query(
        "SELECT id, url, event_type, instance_id, payload, attempts, last_error, created_at, delivery_id, status, next_attempt_at, claimed_at
         FROM webhook_outbox WHERE status = 'parked' AND delivery_id = ?1
         ORDER BY created_at DESC, id DESC LIMIT ?2",
    )
    .bind(delivery_id.to_string())
    .bind(i64::from(limit))
    .fetch_all(&store.pool)
    .await?;
        rows.iter().map(row_to_entry).collect()
    }

    async fn discard_parked_webhook_outbox(&self, id: Uuid) -> Result<bool, StorageError> {
        let store = self;

        let result = sqlx::query("DELETE FROM webhook_outbox WHERE id = ?1 AND status = 'parked'")
            .bind(id.to_string())
            .execute(&store.pool)
            .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn delete_webhook_outbox(&self, id: Uuid) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("DELETE FROM webhook_outbox WHERE id = ?1")
            .bind(id.to_string())
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn claim_due_webhook_outbox(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        use super::webhook_outbox::row_to_entry;

        let storage = self;

        let now_s = ts(now);
        // Same BEGIN IMMEDIATE discipline as `instances::claim_due`: serialize the
        // read-then-mark so two drain loops can't claim the same row (the SQLite
        // analogue of `FOR UPDATE SKIP LOCKED`).
        let mut conn = begin_immediate(&storage.pool).await?;

        let rows = sqlx::query(
        "SELECT id, url, event_type, instance_id, payload, attempts, last_error, created_at, delivery_id, status, next_attempt_at, claimed_at \
         FROM webhook_outbox \
         WHERE status = 'pending' AND (next_attempt_at IS NULL OR next_attempt_at <= ?1) \
         ORDER BY created_at ASC LIMIT ?2",
    )
    .bind(&now_s)
    .bind(i64::from(limit))
    .fetch_all(&mut *conn)
    .await?;
        let mut entries: Vec<WebhookOutboxEntry> =
            rows.iter().map(row_to_entry).collect::<Result<_, _>>()?;
        if !entries.is_empty() {
            let mut qb = sqlx::QueryBuilder::new(
                "UPDATE webhook_outbox SET status='in_flight', claimed_at=",
            );
            qb.push_bind(now_s);
            qb.push(" WHERE id IN (");
            let mut separated = qb.separated(",");
            for e in &entries {
                separated.push_bind(e.id.to_string());
            }
            separated.push_unseparated(")");
            qb.build().execute(&mut *conn).await?;
            for entry in &mut entries {
                entry.status = WebhookOutboxStatus::InFlight;
                entry.claimed_at = Some(now);
            }
        }
        conn.commit().await?;
        Ok(entries)
    }

    async fn claim_webhook_outbox_row(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let storage = self;

        let result = sqlx::query(
        "UPDATE webhook_outbox SET status='in_flight', claimed_at=?2 WHERE id=?1 AND status='pending'",
    )
    .bind(id.to_string())
    .bind(ts(claimed_at))
    .execute(&storage.pool)
    .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn fail_webhook_outbox_attempt(
        &self,
        id: Uuid,
        last_error: &str,
        next_attempt_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
            "UPDATE webhook_outbox \
         SET attempts = attempts + 1, last_error = ?2, \
             status = CASE WHEN ?3 IS NULL THEN 'parked' ELSE 'pending' END, \
             next_attempt_at = ?3, claimed_at = NULL \
         WHERE id = ?1",
        )
        .bind(id.to_string())
        .bind(last_error)
        .bind(next_attempt_at.map(ts))
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn fail_webhook_outbox_attempt_fenced(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
        last_error: &str,
        next_attempt_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        let storage = self;

        let result = sqlx::query(
            "UPDATE webhook_outbox \
         SET attempts = attempts + 1, last_error = ?3, \
             status = CASE WHEN ?4 IS NULL THEN 'parked' ELSE 'pending' END, \
             next_attempt_at = ?4, claimed_at = NULL \
         WHERE id = ?1 AND status = 'in_flight' AND claimed_at = ?2",
        )
        .bind(id.to_string())
        .bind(ts(claimed_at))
        .bind(last_error)
        .bind(next_attempt_at.map(ts))
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn complete_webhook_outbox_claim(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let storage = self;

        let result = sqlx::query(
            "DELETE FROM webhook_outbox WHERE id = ?1 AND status = 'in_flight' AND claimed_at = ?2",
        )
        .bind(id.to_string())
        .bind(ts(claimed_at))
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn recover_stale_webhook_claims(
        &self,
        stale_before: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        let storage = self;

        let result = sqlx::query(
            "UPDATE webhook_outbox SET status='pending', claimed_at=NULL \
         WHERE status='in_flight' AND claimed_at < ?1",
        )
        .bind(ts(stale_before))
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected())
    }

    async fn delete_parked_webhook_outbox_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        let storage = self;

        // Bounded (D-02): short writer-lock holds and a per-call cap; the next
        // tick continues a large backlog.
        super::helpers::bulk_delete_before(
            &storage.pool,
            "DELETE FROM webhook_outbox WHERE id IN \
         (SELECT id FROM webhook_outbox \
          WHERE status='parked' AND created_at < ?1 \
          ORDER BY created_at LIMIT ?2)",
            &ts(cutoff),
        )
        .await
    }

    async fn record_webhook_attempt(
        &self,
        attempt: &orch8_types::webhook_delivery::WebhookDeliveryAttempt,
    ) -> Result<(), StorageError> {
        use super::webhook_deliveries::class_to_str;

        let storage = self;

        sqlx::query(
            "INSERT INTO webhook_delivery_attempts
            (id, delivery_id, url, event_type, instance_id, attempt_number,
             attempted_at, duration_ms, success, status_code, error_class,
             error_excerpt, signed)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
        )
        .bind(attempt.id.to_string())
        .bind(attempt.delivery_id.to_string())
        .bind(&attempt.url)
        .bind(&attempt.event_type)
        .bind(attempt.instance_id.map(|u| u.to_string()))
        .bind(attempt.attempt_number)
        .bind(ts(attempt.attempted_at))
        .bind(attempt.duration_ms)
        .bind(i64::from(attempt.success))
        .bind(attempt.status_code)
        .bind(class_to_str(attempt.error_class))
        .bind(&attempt.error_excerpt)
        .bind(i64::from(attempt.signed))
        .execute(&storage.pool)
        .await?;
        Ok(())
    }

    async fn list_webhook_deliveries(
        &self,
        filter: &orch8_types::webhook_delivery::DeliveryFilter,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_delivery::WebhookDeliverySummary>, StorageError> {
        use super::webhook_deliveries::class_from_str;
        use super::webhook_deliveries::class_to_str;
        use super::webhook_deliveries::parse_uuid;

        let storage = self;

        let rows = sqlx::query(
            "SELECT * FROM (SELECT
            a.delivery_id AS delivery_id,
            MIN(a.url) AS url,
            MIN(a.event_type) AS event_type,
            MIN(a.instance_id) AS instance_id,
            COUNT(*) AS attempts,
            MAX(a.success) AS delivered,
            MIN(a.attempted_at) AS first_attempt_at,
            MAX(a.attempted_at) AS last_attempt_at,
            (SELECT b.error_class FROM webhook_delivery_attempts b
              WHERE b.delivery_id = a.delivery_id
              ORDER BY b.attempt_number DESC LIMIT 1) AS last_error_class
          FROM webhook_delivery_attempts a
          WHERE (?1 IS NULL OR a.url = ?1)
            AND (?2 IS NULL OR a.event_type = ?2)
          GROUP BY a.delivery_id
          HAVING (?3 IS NULL OR MAX(a.success) = ?3)
            AND (?6 IS NULL OR COUNT(CASE WHEN a.instance_id = ?6 THEN 1 END) = COUNT(*))
          ) d
          -- Filter on the final attempt's class *before* LIMIT (see the
          -- Postgres twin).
          WHERE (?5 IS NULL OR d.last_error_class = ?5)
            AND (?7 IS NULL OR d.last_attempt_at >= ?7)
            AND (?8 IS NULL OR d.last_attempt_at < ?8)
            AND (?9 IS NULL OR (d.last_attempt_at, d.delivery_id) < (?9, ?10))
          ORDER BY d.last_attempt_at DESC, d.delivery_id DESC
          LIMIT ?4",
        )
        .bind(&filter.url)
        .bind(&filter.event_type)
        .bind(filter.delivered.map(i64::from))
        .bind(i64::from(limit))
        .bind(class_to_str(filter.error_class))
        .bind(filter.instance_id.map(|id| id.to_string()))
        .bind(filter.last_attempt_from.map(ts))
        .bind(filter.last_attempt_before.map(ts))
        .bind(filter.after.map(|(time, _)| ts(time)))
        .bind(filter.after.map(|(_, id)| id.to_string()))
        .fetch_all(&storage.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            let instance_id: Option<String> = row.get("instance_id");
            let summary = WebhookDeliverySummary {
                delivery_id: parse_uuid(row.get::<&str, _>("delivery_id"))?,
                url: row.get("url"),
                event_type: row.get("event_type"),
                instance_id: instance_id.as_deref().and_then(|s| Uuid::parse_str(s).ok()),
                attempts: row.get("attempts"),
                delivered: row.get::<i64, _>("delivered") != 0,
                first_attempt_at: parse_ts(row.get::<&str, _>("first_attempt_at"))?,
                last_attempt_at: parse_ts(row.get::<&str, _>("last_attempt_at"))?,
                last_error_class: class_from_str(row.get::<Option<&str>, _>("last_error_class")),
            };
            out.push(summary);
        }
        Ok(out)
    }

    async fn get_webhook_delivery_attempts(
        &self,
        delivery_id: Uuid,
    ) -> Result<Vec<orch8_types::webhook_delivery::WebhookDeliveryAttempt>, StorageError> {
        use super::webhook_deliveries::row_to_attempt;

        let storage = self;

        let rows = sqlx::query(
            "SELECT id, delivery_id, url, event_type, instance_id, attempt_number,
                attempted_at, duration_ms, success, status_code, error_class,
                error_excerpt, signed
         FROM webhook_delivery_attempts
         WHERE delivery_id = ?1
         ORDER BY attempt_number ASC",
        )
        .bind(delivery_id.to_string())
        .fetch_all(&storage.pool)
        .await?;
        rows.iter().map(row_to_attempt).collect()
    }

    async fn delete_webhook_attempts_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StorageError> {
        let storage = self;

        // Bounded (D-02): see `postgres::webhook_deliveries::delete_before`.
        super::helpers::bulk_delete_before(
            &storage.pool,
            "DELETE FROM webhook_delivery_attempts WHERE id IN \
         (SELECT id FROM webhook_delivery_attempts WHERE attempted_at < ?1 LIMIT ?2)",
            &ts(cutoff),
        )
        .await
    }

    async fn create_queue_routing_rule(
        &self,
        rule: &orch8_types::queue_routing::QueueRoutingRule,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
        "INSERT INTO queue_routing_rules (id, tenant_id, handler_name, match_queue, queue_override, priority, enabled, created_at, updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
    )
    .bind(rule.id.to_string())
    .bind(&rule.tenant_id)
    .bind(&rule.handler_name)
    .bind(&rule.match_queue)
    .bind(&rule.queue_override)
    .bind(rule.priority)
    .bind(i64::from(rule.enabled))
    .bind(ts(rule.created_at))
    .bind(ts(rule.updated_at))
    .execute(&storage.pool)
    .await?;
        Ok(())
    }

    async fn list_queue_routing_rules(
        &self,
        tenant_id: Option<&TenantId>,
        handler_name: Option<&str>,
    ) -> Result<Vec<orch8_types::queue_routing::QueueRoutingRule>, StorageError> {
        use super::queue_routing::row_to_rule;

        let storage = self;

        let mut qb = sqlx::QueryBuilder::new(
            "SELECT id, tenant_id, handler_name, match_queue, queue_override, priority, enabled, created_at, updated_at FROM queue_routing_rules WHERE 1=1",
        );
        if let Some(t) = tenant_id {
            qb.push(" AND tenant_id=").push_bind(t.as_str());
        }
        if let Some(h) = handler_name {
            qb.push(" AND handler_name=").push_bind(h);
        }
        qb.push(" ORDER BY priority DESC, created_at ASC");
        let rows = qb.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_rule).collect()
    }

    async fn get_queue_routing_rule(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::queue_routing::QueueRoutingRule>, StorageError> {
        use super::queue_routing::row_to_rule;

        let storage = self;

        let row = sqlx::query(
        "SELECT id, tenant_id, handler_name, match_queue, queue_override, priority, enabled, created_at, updated_at FROM queue_routing_rules WHERE id = ?1",
    )
    .bind(id.to_string())
    .fetch_optional(&storage.pool)
    .await?;
        row.as_ref().map(row_to_rule).transpose()
    }

    async fn delete_queue_routing_rule(&self, id: Uuid) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("DELETE FROM queue_routing_rules WHERE id = ?1")
            .bind(id.to_string())
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn enqueue_worker_command(
        &self,
        command: &orch8_types::worker::WorkerCommand,
    ) -> Result<(), StorageError> {
        let storage = self;
        let cmd = command;

        let payload = serde_json::to_string(&cmd.payload)?;
        sqlx::query(
        "INSERT INTO worker_commands (id, worker_id, command, payload, created_at, tenant_id) VALUES (?1,?2,?3,?4,?5,?6)",
    )
    .bind(cmd.id.to_string())
    .bind(&cmd.worker_id)
    .bind(cmd.command.to_string())
    .bind(&payload)
    .bind(ts(cmd.created_at))
    .bind(&cmd.tenant_id)
    .execute(&storage.pool)
    .await?;
        Ok(())
    }

    async fn list_worker_commands(
        &self,
        worker_id: &str,
    ) -> Result<Vec<orch8_types::worker::WorkerCommand>, StorageError> {
        worker_commands::list(self, worker_id, None).await
    }

    async fn list_scoped_worker_commands(
        &self,
        worker_id: &str,
        tenant_id: &str,
    ) -> Result<Vec<orch8_types::worker::WorkerCommand>, StorageError> {
        worker_commands::list(self, worker_id, Some(tenant_id)).await
    }

    async fn delete_worker_command(&self, id: Uuid) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("DELETE FROM worker_commands WHERE id = ?1")
            .bind(id.to_string())
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn list_worker_version_rollouts(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::worker::WorkerVersionRollout>, StorageError> {
        use super::worker_version_pins::ROLLOUT_COLUMNS;
        use super::worker_version_pins::row_to_rollout;

        let storage = self;

        let mut query = sqlx::QueryBuilder::new("SELECT ");
        query
            .push(ROLLOUT_COLUMNS)
            .push(" FROM worker_version_pins WHERE (active OR staged_min_version IS NOT NULL)");
        if let Some(tenant_id) = tenant_id {
            query.push(" AND tenant_id=").push_bind(tenant_id);
        }
        query.push(" ORDER BY tenant_id, handler_name");
        let rows = query.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_rollout).collect()
    }

    async fn stage_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
        min_version: &str,
    ) -> Result<orch8_types::worker::WorkerVersionRollout, StorageError> {
        use super::worker_version_pins::ROLLOUT_COLUMNS;
        use super::worker_version_pins::row_to_rollout;

        let storage = self;

        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO worker_version_pins
            (tenant_id, handler_name, min_version, active, staged_min_version,
             rollout_revision, created_at, updated_at)
         VALUES (?1, ?2, '', false, ?3, ?4, ?5, ?5)
         ON CONFLICT (tenant_id, handler_name) DO UPDATE
         SET staged_min_version = excluded.staged_min_version,
             rollout_revision = excluded.rollout_revision,
             updated_at = excluded.updated_at
         RETURNING {ROLLOUT_COLUMNS}",
        )))
        .bind(tenant_id)
        .bind(handler_name)
        .bind(min_version)
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(ts(chrono::Utc::now()))
        .fetch_one(&storage.pool)
        .await?;
        row_to_rollout(&row)
    }

    async fn change_worker_version_rollout(
        &self,
        tenant_id: &str,
        handler_name: &str,
        revision: uuid::Uuid,
        action: orch8_types::worker::WorkerVersionRolloutAction,
    ) -> Result<Option<orch8_types::worker::WorkerVersionRollout>, StorageError> {
        use super::worker_version_pins::ROLLOUT_COLUMNS;
        use super::worker_version_pins::row_to_rollout;

        let storage = self;

        let (changes, predicate) = match action {
            WorkerVersionRolloutAction::Promote => (
                "previous_min_version = CASE WHEN active THEN min_version END,
             can_rollback = true, active = true, min_version = staged_min_version",
                "staged_min_version IS NOT NULL",
            ),
            WorkerVersionRolloutAction::Rollback => (
                "active = previous_min_version IS NOT NULL,
             min_version = COALESCE(previous_min_version, ''),
             previous_min_version = NULL, can_rollback = false",
                "can_rollback",
            ),
            WorkerVersionRolloutAction::Discard => {
                ("active = active", "staged_min_version IS NOT NULL")
            }
        };
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE worker_version_pins SET {changes}, staged_min_version = NULL,
                rollout_revision = ?4, updated_at = ?5
         WHERE tenant_id = ?1 AND handler_name = ?2 AND rollout_revision = ?3
               AND {predicate}
         RETURNING {ROLLOUT_COLUMNS}",
        )))
        .bind(tenant_id)
        .bind(handler_name)
        .bind(revision.to_string())
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(ts(chrono::Utc::now()))
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref().map(row_to_rollout).transpose()
    }

    async fn placement_queue_evidence(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
    ) -> Result<Vec<orch8_types::placement::PlacementQueueEvidence>, StorageError> {
        let storage = self;

        let rows: Vec<(String, Option<String>, i64, String)> = sqlx::query_as(
            "SELECT wt.handler_name, wt.queue_name, COUNT(*), MIN(wt.created_at)
         FROM worker_tasks wt JOIN task_instances ti ON ti.id = wt.instance_id
         WHERE ti.tenant_id = ?1 AND wt.state = 'pending' AND wt.awaiting_dispatch = 0
           AND ti.state NOT IN ('completed', 'failed', 'cancelled')
         GROUP BY wt.handler_name, wt.queue_name",
        )
        .bind(tenant_id.as_str())
        .fetch_all(&storage.pool)
        .await?;
        rows.into_iter()
            .map(|(handler_name, queue_name, count, oldest_pending_at)| {
                Ok(orch8_types::placement::PlacementQueueEvidence {
                    handler_name,
                    queue_name,
                    pending_tasks: u64::try_from(count).unwrap_or_default(),
                    oldest_pending_at: super::helpers::parse_ts(&oldest_pending_at)?,
                })
            })
            .collect()
    }

    async fn upsert_worker_version_pin(
        &self,
        pin: &orch8_types::worker::WorkerVersionPin,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query(
        "INSERT INTO worker_version_pins (tenant_id, handler_name, min_version, created_at, updated_at) VALUES (?1,?2,?3,?4,?5) ON CONFLICT(tenant_id, handler_name) DO UPDATE SET min_version=excluded.min_version, updated_at=excluded.updated_at, active=true, staged_min_version=NULL, previous_min_version=NULL, can_rollback=false, rollout_revision=NULL",
    )
    .bind(&pin.tenant_id)
    .bind(&pin.handler_name)
    .bind(&pin.min_version)
    .bind(ts(pin.created_at))
    .bind(ts(pin.updated_at))
    .execute(&storage.pool)
    .await?;
        Ok(())
    }

    async fn get_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
    ) -> Result<Option<orch8_types::worker::WorkerVersionPin>, StorageError> {
        use super::worker_version_pins::row_to_pin;

        let storage = self;

        let row = sqlx::query(
        "SELECT tenant_id, handler_name, min_version, created_at, updated_at FROM worker_version_pins WHERE tenant_id = ?1 AND handler_name = ?2 AND active",
    )
    .bind(tenant_id)
    .bind(handler_name)
    .fetch_optional(&storage.pool)
    .await?;
        row.as_ref().map(row_to_pin).transpose()
    }

    async fn list_worker_version_pins(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::worker::WorkerVersionPin>, StorageError> {
        use super::worker_version_pins::row_to_pin;

        let storage = self;

        let mut qb = sqlx::QueryBuilder::new(
            "SELECT tenant_id, handler_name, min_version, created_at, updated_at FROM worker_version_pins WHERE active",
        );
        if let Some(t) = tenant_id {
            qb.push(" AND tenant_id=").push_bind(t);
        }
        qb.push(" ORDER BY tenant_id, handler_name");
        let rows = qb.build().fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_pin).collect()
    }

    async fn delete_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("DELETE FROM worker_version_pins WHERE tenant_id = ?1 AND handler_name = ?2")
            .bind(tenant_id)
            .bind(handler_name)
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn upsert_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
    ) -> Result<(), StorageError> {
        use super::helpers::ts;
        use super::queue_dispatch::mode_str;
        let storage = self;
        let cfg = config;

        sqlx::query(
        "INSERT INTO queue_dispatch (tenant_id, queue_name, mode, push_url, secret, created_at, updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(tenant_id, queue_name) DO UPDATE SET mode=excluded.mode, push_url=excluded.push_url, secret=excluded.secret, updated_at=excluded.updated_at",
    )
    .bind(&cfg.tenant_id)
    .bind(&cfg.queue_name)
    .bind(mode_str(cfg.mode))
    .bind(&cfg.push_url)
    .bind(&cfg.secret)
    .bind(ts(cfg.created_at))
    .bind(ts(cfg.updated_at))
    .execute(&storage.pool)
    .await?;
        Ok(())
    }

    async fn set_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
        preserve_secret: bool,
    ) -> Result<orch8_types::queue_dispatch::QueueDispatchConfig, StorageError> {
        use super::queue_dispatch::mode_str;
        use super::queue_dispatch::row_to_config;

        let storage = self;
        let cfg = config;

        let row = sqlx::query(
        "INSERT INTO queue_dispatch (tenant_id, queue_name, mode, push_url, secret, created_at, updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(tenant_id, queue_name) DO UPDATE SET mode=excluded.mode, push_url=excluded.push_url, secret=CASE WHEN ?8 THEN queue_dispatch.secret ELSE excluded.secret END, updated_at=excluded.updated_at RETURNING tenant_id, queue_name, mode, push_url, secret, created_at, updated_at",
    )
    .bind(&cfg.tenant_id)
    .bind(&cfg.queue_name)
    .bind(mode_str(cfg.mode))
    .bind(&cfg.push_url)
    .bind(&cfg.secret)
    .bind(ts(cfg.created_at))
    .bind(ts(cfg.updated_at))
    .bind(preserve_secret)
    .fetch_one(&storage.pool)
    .await?;
        row_to_config(&row, true)
    }

    async fn get_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        use super::queue_dispatch::row_to_config;
        let storage = self;

        let row = sqlx::query(
        "SELECT tenant_id, queue_name, mode, push_url, secret, created_at, updated_at FROM queue_dispatch WHERE tenant_id = ?1 AND queue_name = ?2",
    )
    .bind(tenant_id)
    .bind(queue_name)
    .fetch_optional(&storage.pool)
    .await?;
        row.as_ref().map(|r| row_to_config(r, true)).transpose()
    }

    async fn get_queue_dispatch_metadata(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        use super::queue_dispatch::row_to_config;

        let storage = self;

        let row = sqlx::query(
            "SELECT tenant_id, queue_name, mode, push_url, created_at, updated_at
         FROM queue_dispatch WHERE tenant_id = ?1 AND queue_name = ?2",
        )
        .bind(tenant_id)
        .bind(queue_name)
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref()
            .map(|row| row_to_config(row, false))
            .transpose()
    }

    async fn review_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<(orch8_types::queue_dispatch::QueueDispatchConfig, String)>, StorageError>
    {
        use super::queue_dispatch::row_to_config;

        let storage = self;

        let row = sqlx::query(
            "SELECT tenant_id, queue_name, mode, push_url, created_at, updated_at, revision
         FROM queue_dispatch WHERE tenant_id = ?1 AND queue_name = ?2",
        )
        .bind(tenant_id)
        .bind(queue_name)
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref()
            .map(|row| Ok((row_to_config(row, false)?, row.try_get("revision")?)))
            .transpose()
    }

    async fn set_reviewed_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
        preserve_secret: bool,
        expected_revision: Option<&str>,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        use super::queue_dispatch::mode_str;
        use super::queue_dispatch::row_to_config;

        let storage = self;
        let cfg = config;
        let revision = expected_revision;

        let row = if let Some(revision) = revision {
            sqlx::query(
                "UPDATE queue_dispatch
             SET mode = ?3, push_url = ?4, secret = CASE WHEN ?7 THEN secret ELSE ?5 END,
                 updated_at = ?6
             WHERE tenant_id = ?1 AND queue_name = ?2 AND revision = ?8
             RETURNING tenant_id, queue_name, mode, push_url, created_at, updated_at",
            )
            .bind(&cfg.tenant_id)
            .bind(&cfg.queue_name)
            .bind(mode_str(cfg.mode))
            .bind(&cfg.push_url)
            .bind(&cfg.secret)
            .bind(ts(cfg.updated_at))
            .bind(preserve_secret)
            .bind(revision)
            .fetch_optional(&storage.pool)
            .await?
        } else {
            sqlx::query(
            "INSERT INTO queue_dispatch (tenant_id, queue_name, mode, push_url, secret, created_at, updated_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7)
             ON CONFLICT (tenant_id, queue_name) DO NOTHING
             RETURNING tenant_id, queue_name, mode, push_url, created_at, updated_at",
        )
        .bind(&cfg.tenant_id)
        .bind(&cfg.queue_name)
        .bind(mode_str(cfg.mode))
        .bind(&cfg.push_url)
        .bind(&cfg.secret)
        .bind(ts(cfg.created_at))
        .bind(ts(cfg.updated_at))
        .fetch_optional(&storage.pool)
        .await?
        };
        row.as_ref()
            .map(|row| row_to_config(row, false))
            .transpose()
    }

    async fn delete_reviewed_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
        expected_revision: &str,
    ) -> Result<bool, StorageError> {
        let storage = self;
        let revision = expected_revision;

        let result = sqlx::query(
            "DELETE FROM queue_dispatch WHERE tenant_id = ?1 AND queue_name = ?2 AND revision = ?3",
        )
        .bind(tenant_id)
        .bind(queue_name)
        .bind(revision)
        .execute(&storage.pool)
        .await?;
        Ok(result.rows_affected() != 0)
    }

    async fn list_queue_dispatch(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        use super::queue_dispatch::row_to_config;
        let storage = self;

        let mut qb = sqlx::QueryBuilder::new(
            "SELECT tenant_id, queue_name, mode, push_url, created_at, updated_at FROM queue_dispatch WHERE 1=1",
        );
        if let Some(t) = tenant_id {
            qb.push(" AND tenant_id=").push_bind(t);
        }
        qb.push(" ORDER BY tenant_id, queue_name");
        let rows = qb.build().fetch_all(&storage.pool).await?;
        rows.iter().map(|r| row_to_config(r, false)).collect()
    }

    async fn delete_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<(), StorageError> {
        let storage = self;

        sqlx::query("DELETE FROM queue_dispatch WHERE tenant_id = ?1 AND queue_name = ?2")
            .bind(tenant_id)
            .bind(queue_name)
            .execute(&storage.pool)
            .await?;
        Ok(())
    }

    async fn append_step_logs(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
        entries: &[orch8_types::step_log::StepLogEntry],
    ) -> Result<(), StorageError> {
        use super::step_logs::append_on;

        let storage = self;

        let mut tx = storage.pool.begin().await?;
        append_on(&mut tx, instance_id, block_id, entries).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn list_step_logs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::step_log::StepLog>, StorageError> {
        let storage = self;

        let rows = sqlx::query(
        "SELECT block_id, ts, level, message FROM step_logs WHERE instance_id = ?1 ORDER BY ts ASC",
    )
    .bind(instance_id.to_string())
    .fetch_all(&storage.pool)
    .await?;
        rows.iter()
            .map(|row| {
                Ok(StepLog {
                    block_id: row.get("block_id"),
                    ts: parse_ts(row.get::<&str, _>("ts"))?,
                    level: row.get("level"),
                    message: row.get("message"),
                })
            })
            .collect()
    }
}
