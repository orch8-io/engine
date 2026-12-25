//! Native postgres implementation of `WorkerStore`.

use super::PostgresStorage;
use super::rows::WorkerTaskRow;
use super::rows::worker_task_columns;

use super::async_trait;
use super::misc;
use super::worker_claim;
use super::worker_commands;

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

use orch8_types::worker::WorkerAttemptEventKind;
use orch8_types::worker::WorkerClaim;

use orch8_types::worker::WorkerTask;
use orch8_types::worker::WorkerTaskAttemptEvent;

use orch8_types::worker::WorkerVersionRolloutAction;

use sqlx::FromRow as _;
use sqlx::Row;
use std::time::Duration;
use uuid::Uuid;

#[async_trait]
impl crate::WorkerStore for PostgresStorage {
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
        let mut tx = store.pool.begin().await?;
        let result = async {
        let rows = sqlx::query("SELECT r.id,r.record,r.report_applied,r.breaker_applied,r.breaker_generation FROM worker_report_intents r WHERE r.acked=FALSE AND (r.lease_until IS NULL OR r.lease_until<=$1) AND ($2 IS NULL OR r.task_id=$2) AND (r.breaker_applied OR NOT EXISTS(SELECT 1 FROM worker_report_intents earlier WHERE earlier.tenant_id=r.tenant_id AND earlier.record->'scope'->>'handler'=r.record->'scope'->>'handler' AND NOT earlier.breaker_applied AND earlier.breaker_generation<r.breaker_generation)) ORDER BY r.created_at,r.id LIMIT $3 FOR UPDATE OF r SKIP LOCKED")
            .bind(now).bind(task).bind(i64::from(limit)).fetch_all(&mut *tx).await?;
        let mut claims = Vec::new();
        for row in rows {
            let token = Uuid::now_v7();
            sqlx::query("UPDATE worker_report_intents SET lease_token=$1,lease_until=$2 WHERE id=$3 AND acked=FALSE")
                .bind(token).bind(lease_until).bind(row.get::<Uuid,_>("id")).execute(&mut *tx).await?;
            claims.push(WorkerReportClaim { breaker_generation: row.get("breaker_generation"), report: serde_json::from_value(row.get("record"))?, lease_token: token, lease_until, report_applied: row.get("report_applied"), breaker_applied: row.get("breaker_applied") });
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
        let mut tx = store.pool.begin().await?;
        let result = async {
        let Some((applied,_)) = locked_on(&mut tx, &application.claim).await? else { return Ok(false) };
        if applied { return Ok(true) }
        if let Some(entry) = &application.provenance {
            sqlx::query("SELECT continuity_id FROM continuity_executions WHERE tenant_id=$1 AND continuity_id=$2 FOR UPDATE").bind(entry.tenant_id.as_str()).bind(entry.continuity_id.into_uuid()).fetch_one(&mut *tx).await?;
            let head: Option<String> = sqlx::query_scalar("SELECT h.entry_sha256 FROM provenance_entries h WHERE h.tenant_id=$1 AND h.continuity_id=$2 AND NOT EXISTS(SELECT 1 FROM provenance_entries c WHERE c.tenant_id=h.tenant_id AND c.continuity_id=h.continuity_id AND c.previous_sha256=h.entry_sha256) LIMIT 1")
                .bind(entry.tenant_id.as_str()).bind(entry.continuity_id.into_uuid()).fetch_optional(&mut *tx).await?;
            if head != entry.previous_sha256 { return Ok(false) }
            sqlx::query("INSERT INTO provenance_entries(id,continuity_id,tenant_id,epoch,entry_sha256,previous_sha256,record,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)")
                .bind(entry.id).bind(entry.continuity_id.into_uuid()).bind(entry.tenant_id.as_str()).bind(crate::worker_claim::sql_counter(entry.epoch.get())?)
                .bind(&entry.entry_sha256).bind(&entry.previous_sha256).bind(serde_json::to_value(entry)?).bind(entry.created_at).execute(&mut *tx).await?;
        }
        let scope=application.claim.report.scope();
        super::step_logs::append_on(&mut tx,scope.instance,&scope.block,&application.logs).await?;
        if let Some(audit)=&application.audit { super::audit::append_on(&mut tx,audit).await?; }
        sqlx::query("UPDATE worker_report_intents SET report_applied=TRUE WHERE id=$1").bind(scope.id).execute(&mut *tx).await?;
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
        "SELECT applied_generation<=$3 AND NOT EXISTS(SELECT 1 FROM worker_report_intents WHERE tenant_id=$1 AND record->'scope'->>'handler'=$2 AND NOT breaker_applied AND breaker_generation<$3) FROM circuit_breaker_order WHERE tenant_id=$1 AND handler=$2",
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
            "SELECT record,breaker_applied FROM worker_report_intents WHERE id=$1 AND tenant_id=$2",
        )
        .bind(claim.report.scope().id)
        .bind(claim.report.scope().tenant.as_str())
        .fetch_optional(&store.pool)
        .await?
        .ok_or_else(invalid)?;
        let stored: WorkerReportSubmission = serde_json::from_value(row.get("record"))?;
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
        let mut tx = store.pool.begin().await?;
        let result=async {
        let Some((report_applied,accounted))=locked_on(&mut tx,claim).await? else { return Ok(false) };
        if !report_applied { return Ok(false) }
        if accounted { return Ok(true) }
        let scope=claim.report.scope();
        let last=super::breaker_order::applied_on(&mut tx,&scope.tenant,&scope.handler).await?;
        if last<=claim.breaker_generation {
        // Existing claims may predate claim ordering. Serialize this check with
        // every accounting writer on the durable breaker-order row.
        let blocked:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM worker_report_intents WHERE tenant_id=$1 AND record->'scope'->>'handler'=$2 AND NOT breaker_applied AND breaker_generation<$3)")
            .bind(scope.tenant.as_str()).bind(&scope.handler).bind(claim.breaker_generation).fetch_one(&mut *tx).await?;
        if blocked { return Ok(false) }
        if let Some(change)=change { match change {
            WorkerBreakerChange::Upsert(state)=>{
                sqlx::query("INSERT INTO circuit_breakers(tenant_id,handler,state,failure_count,failure_threshold,cooldown_secs,opened_at) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(tenant_id,handler) DO UPDATE SET state=excluded.state,failure_count=excluded.failure_count,failure_threshold=excluded.failure_threshold,cooldown_secs=excluded.cooldown_secs,opened_at=excluded.opened_at")
                    .bind(state.tenant_id.as_str()).bind(&state.handler).bind(state.state.to_string()).bind(i32::try_from(state.failure_count).map_err(|_|invalid())?).bind(i32::try_from(state.failure_threshold).map_err(|_|invalid())?).bind(crate::worker_claim::sql_counter(state.cooldown_secs)?).bind(state.opened_at).execute(&mut *tx).await?;
            }
            WorkerBreakerChange::Delete{tenant,handler}=>{sqlx::query("DELETE FROM circuit_breakers WHERE tenant_id=$1 AND handler=$2").bind(tenant.as_str()).bind(handler).execute(&mut *tx).await?;}
        }}
        super::breaker_order::mark_on(&mut tx,&scope.tenant,&scope.handler,claim.breaker_generation).await?;
        }
        sqlx::query("UPDATE worker_report_intents SET breaker_applied=TRUE WHERE id=$1").bind(claim.report.scope().id).execute(&mut *tx).await?;
        Ok(true)
    }.await;
        super::finish_transaction(tx, result).await
    }
    async fn ack_worker_report(
        &self,
        claim: &crate::worker_report::WorkerReportClaim,
    ) -> Result<bool, StorageError> {
        let store = self;

        let changed=sqlx::query("UPDATE worker_report_intents SET acked=TRUE,continuity_id=NULL,lease_token=NULL,lease_until=NULL WHERE id=$1 AND tenant_id=$2 AND lease_token=$3 AND lease_until>clock_timestamp() AND report_applied=TRUE AND breaker_applied=TRUE AND acked=FALSE")
        .bind(claim.report.scope().id).bind(claim.report.scope().tenant.as_str()).bind(claim.lease_token).execute(&store.pool).await?.rows_affected();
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
        let row=sqlx::query("SELECT CASE WHEN octet_length(d.record)<=16384 THEN d.record END AS record FROM worker_issued_delegation_contexts d JOIN worker_issued_claims c ON c.task_id=d.task_id AND c.claim_epoch=d.claim_epoch AND c.tenant_id=d.tenant_id AND c.worker_id=d.worker_id WHERE d.tenant_id=$1 AND d.task_id=$2 AND d.claim_epoch=$3 AND d.worker_id=$4")
        .bind(tenant.as_str()).bind(task_id).bind(epoch).bind(&claim.worker_id).fetch_optional(&store.pool).await?;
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
        let row = sqlx::query("SELECT * FROM worker_callback_tokens WHERE token=$1 AND ($2::text IS NULL OR tenant_id=$2) AND expires_at>clock_timestamp()")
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
        let row=sqlx::query("SELECT tenant_id,instance_id,worker_id,record FROM worker_issued_claims WHERE task_id=$1 AND claim_epoch=$2 AND ($3::text IS NULL OR tenant_id=$3)")
        .bind(task_id).bind(epoch).bind(tenant.map(TenantId::as_str)).fetch_optional(&store.pool).await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let value: WorkerIssuedClaim = serde_json::from_value(row.get("record"))?;
        value.validate()?;
        if value.task_id != task_id
            || value.claim.claim_epoch != claim.claim_epoch
            || value.claim.worker_id != row.get::<String, _>("worker_id")
            || value.tenant_id.as_str() != row.get::<String, _>("tenant_id")
            || row.get::<Uuid, _>("instance_id") != value.instance_id.into_uuid()
        {
            return Err(invalid());
        }
        Ok((value.claim == *claim).then_some(value))
    }

    async fn create_worker_task(&self, task: &WorkerTask) -> Result<(), StorageError> {
        use super::workers::insert_task_query;

        let store = self;

        let mut tx = store.pool.begin().await?;
        let result = async {
            if let Some(row) = insert_task_query(task, false)?
                .fetch_optional(&mut *tx)
                .await?
            {
                use sqlx::Row as _;
                super::worker_invocations::capture(&mut tx, row.get("id"), None).await?;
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
            WorkerDispatchSelection::Tree { node_id } => Some(node_id.into_uuid()),
            WorkerDispatchSelection::Flat { .. } => None,
        };
        // One statement supplies one MVCC snapshot for the parent, node and owner.
        let row = sqlx::query("SELECT node.activation_id, COALESCE((parent.context->'runtime'->>'dry_run')::boolean,false) AS dry_run, EXISTS(SELECT 1 FROM continuity_locations cl WHERE cl.tenant_id=parent.tenant_id AND cl.instance_id=parent.id) AS owner_history, (SELECT ce.record FROM continuity_executions ce WHERE ce.tenant_id=parent.tenant_id AND ce.record->>'current_instance_id'=parent.id::text) AS owner FROM task_instances parent LEFT JOIN execution_tree node ON node.id=$6 AND node.instance_id=parent.id AND node.block_id=$7 AND node.state IN ('pending','running','waiting') WHERE parent.id=$1 AND parent.tenant_id=$2 AND parent.sequence_id=$3 AND parent.state='running' AND parent.claimed_at=$4 AND parent.context->'runtime'->>'run_id'=$5 AND (($6::uuid IS NOT NULL AND node.id IS NOT NULL) OR ($6::uuid IS NULL AND NOT EXISTS (SELECT 1 FROM execution_tree tree WHERE tree.instance_id=parent.id))) AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=parent.id) AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=parent.id AND cut.state IN ('captured','sealed'))")
        .bind(instance.id.into_uuid()).bind(instance.tenant_id.as_str()).bind(instance.sequence_id.into_uuid()).bind(claim).bind(run).bind(node_id).bind(block_id.as_str()).fetch_optional(&store.pool).await?;
        let Some(row) = row else { return Ok(None) };
        if row.get::<bool, _>("dry_run") != instance.context.runtime.dry_run {
            return Ok(None);
        }
        let owner = row
            .get::<Option<serde_json::Value>, _>("owner")
            .map(serde_json::from_value)
            .transpose()?;
        if owner.is_none() && row.get::<bool, _>("owner_history") {
            return Ok(None);
        }
        Ok(preparation_fence(
            instance,
            block_id,
            selection,
            row.get("activation_id"),
            owner,
        ))
    }

    async fn admit_worker_dispatch(
        &self,
        intent: &crate::worker_admission::WorkerDispatchIntent,
    ) -> Result<crate::worker_admission::WorkerDispatchPublication, StorageError> {
        use super::worker_admission::invalid;
        use super::worker_admission::publish_on;

        let store = self;

        i16::try_from(intent.task.attempt).map_err(|_| invalid())?;
        intent.validate_stored()?;
        let mut tx = store.pool.begin().await?;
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
         FROM worker_tasks wt WHERE wt.instance_id=$1 AND wt.state IN ('pending','claimed')
         AND ($2::uuid IS NULL OR wt.id>$2) ORDER BY wt.id LIMIT $3",
    )
    .bind(instance.id.into_uuid())
    .bind(after)
    .bind(i64::from(limit.min(1000)))
    .fetch_all(&mut *conn)
    .await?;
        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            let task = super::rows::WorkerTaskRow::from_row(&row)?.into_task()?;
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
                let actual: Option<Uuid> = sqlx::query_scalar(
                "SELECT activation_id FROM execution_tree WHERE id=$1 AND instance_id=$2 AND block_id=$3
                 AND state IN ('pending','running','waiting')",
            )
            .bind(node_id.into_uuid())
            .bind(instance.id.into_uuid())
            .bind(task.block_id.as_str())
            .fetch_optional(&mut *conn)
            .await?;
                if actual != Some(*activation_id) {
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
        let mut tx = store.pool.begin().await?;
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
        let store = self;

        let row = sqlx::query_as::<_, WorkerTaskRow>(concat!(
            "SELECT ",
            worker_task_columns!(),
            " FROM worker_tasks WHERE id = $1"
        ))
        .bind(task_id)
        .fetch_optional(&store.pool)
        .await?;
        row.map(WorkerTaskRow::into_task).transpose()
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

        let row=sqlx::query("SELECT tenant_id,instance_id,record FROM worker_accepted_outcomes WHERE task_id=$1 AND ($2 IS NULL OR tenant_id=$2)")
        .bind(task_id).bind(tenant.map(TenantId::as_str)).fetch_optional(&store.pool).await?;
        let Some(row) = row else { return Ok(None) };
        let outcome = crate::worker_outcome::decode_record(row.get("record"))?;
        outcome.validate(
            &TenantId::unchecked(row.get::<String, _>("tenant_id")),
            task_id,
            InstanceId::from_uuid(row.get("instance_id")),
        )?;
        Ok((outcome.claim == *claim).then_some(outcome))
    }
    async fn claim_worker_outcome_recovery_page(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::worker_outcome::WorkerOutcomeRecovery>, StorageError> {
        use super::worker_outcome::recovery_page_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
        let result = recovery_page_on(&mut tx, limit).await;
        super::finish_transaction(tx, result).await
    }
    async fn apply_worker_outcome_integration(
        &self,
        integration: &crate::worker_outcome::WorkerOutcomeIntegration,
    ) -> Result<crate::worker_outcome::WorkerOutcomeApplication, StorageError> {
        use super::worker_outcome::apply_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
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

    async fn fail_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        message: &str,
        retryable: bool,
    ) -> Result<bool, StorageError> {
        use super::workers::insert_attempt_events;
        use super::workers::transition_event;
        use super::workers::workflow_deadline_live;
        use orch8_types::worker::WorkerAttemptEventKind;
        let store = self;

        let mut tx = store.pool.begin().await?;
        let row: Option<(i64,)> = sqlx::query_as(concat!(
            r"UPDATE worker_tasks
          SET state = 'failed', error_message = $3, error_retryable = $4, completed_at = NOW()
          WHERE id = $1 AND worker_id = $2 AND claim_epoch = $5 AND state = 'claimed' AND ",
            workflow_deadline_live!(),
            r"
          RETURNING claim_epoch"
        ))
        .bind(task_id)
        .bind(&claim.worker_id)
        .bind(message)
        .bind(retryable)
        .bind(crate::worker_claim::sql_counter(claim.claim_epoch)?)
        .fetch_optional(&mut *tx)
        .await?;
        if row.is_some() {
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
        Ok(row.is_some())
    }

    async fn heartbeat_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<bool, StorageError> {
        use super::workers::workflow_deadline_live;
        let store = self;

        let result = sqlx::query(concat!(
            "UPDATE worker_tasks SET heartbeat_at = clock_timestamp() \
         WHERE id = $1 AND worker_id = $2 AND claim_epoch = $3 AND state = 'claimed' AND ",
            workflow_deadline_live!()
        ))
        .bind(task_id)
        .bind(&claim.worker_id)
        .bind(crate::worker_claim::sql_counter(claim.claim_epoch)?)
        .execute(&store.pool)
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
        use super::workers::workflow_deadline_live;
        use orch8_types::error::StorageError;
        let store = self;

        let expected = i64::try_from(expected_seq)
            .map_err(|_| StorageError::Query("checkpoint sequence exceeds BIGINT".into()))?;
        let next = expected
            .checked_add(1)
            .ok_or_else(|| StorageError::Query("checkpoint sequence overflow".into()))?;
        let encoded = super::json_encoding::encode(checkpoint)?;
        let result = sqlx::query(
        concat!("UPDATE worker_tasks
         SET heartbeat_at = clock_timestamp(), resume_checkpoint = $5, checkpoint_seq = $6, checkpoint_encoding=$7
         WHERE id = $1 AND worker_id = $2 AND claim_epoch = $3
           AND state = 'claimed' AND checkpoint_seq = $4 AND ", workflow_deadline_live!()),
    )
    .bind(task_id)
    .bind(&claim.worker_id)
    .bind(crate::worker_claim::sql_counter(claim.claim_epoch)?)
    .bind(expected)
    .bind(encoded.value)
    .bind(next)
    .bind(encoded.encoding)
    .execute(&store.pool)
    .await?;
        Ok((result.rows_affected() == 1).then_some(next as u64))
    }

    async fn record_worker_task_attempt_event(
        &self,
        event: &WorkerTaskAttemptEvent,
    ) -> Result<(), StorageError> {
        use super::workers::insert_attempt_events;

        let store = self;

        let mut tx = store.pool.begin().await?;
        insert_attempt_events(&mut tx, std::slice::from_ref(event)).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn list_worker_task_attempt_events(
        &self,
        task_id: Uuid,
        limit: u32,
    ) -> Result<Vec<WorkerTaskAttemptEvent>, StorageError> {
        type Row = (
            Uuid,
            Uuid,
            i64,
            Option<String>,
            String,
            Option<String>,
            chrono::DateTime<chrono::Utc>,
        );

        let store = self;

        let rows: Vec<Row> = sqlx::query_as(
            "SELECT id,task_id,claim_epoch,worker_id,event,reason,created_at \
         FROM worker_task_attempt_events WHERE task_id=$1 \
         ORDER BY created_at ASC,id ASC LIMIT $2",
        )
        .bind(task_id)
        .bind(i64::from(limit.min(1000)))
        .fetch_all(&store.pool)
        .await?;
        rows.into_iter()
            .map(
                |(id, task_id, epoch, worker_id, event, reason, created_at)| {
                    Ok(WorkerTaskAttemptEvent {
                        id,
                        task_id,
                        claim_epoch: u64::try_from(epoch)
                            .map_err(|_| StorageError::Query("negative claim_epoch".into()))?,
                        worker_id,
                        event: event.parse().map_err(StorageError::Query)?,
                        reason,
                        created_at,
                    })
                },
            )
            .collect()
    }

    async fn delete_worker_task(&self, task_id: Uuid) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("DELETE FROM worker_tasks WHERE id = $1")
            .bind(task_id)
            .execute(&store.pool)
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
        let store = self;

        let mut tx = store.pool.begin().await?;
        let result = async {
    if !super::worker_invocations::lock_source_on(&mut tx, instance_id).await? {
        return Err(StorageError::Conflict("retry parent is missing".into()));
    }

    // Match enqueue/resolution ordering: native parent before worker row/index.
    sqlx::query("SELECT id FROM task_instances WHERE id=$1 FOR UPDATE")
        .bind(instance_id.into_uuid())
        .fetch_optional(&mut *tx)
        .await?;

    let block: Option<String> = sqlx::query_scalar(
        "SELECT block_id FROM worker_tasks WHERE id=$1 AND instance_id=$2 FOR UPDATE",
    )
    .bind(old_task_id)
    .bind(instance_id.into_uuid())
    .fetch_optional(&mut *tx)
    .await?;
    if new_task.instance_id != instance_id || block.as_deref() != Some(new_task.block_id.as_str()) {
        return Err(StorageError::Conflict(
            "retry targets do not match the original worker dispatch".into(),
        ));
    }
    if let Some(nid) = node_id {
        let valid: Option<Uuid> = sqlx::query_scalar("SELECT id FROM execution_tree WHERE id=$1 AND instance_id=$2 AND block_id=$3 FOR UPDATE")
            .bind(nid.into_uuid()).bind(instance_id.into_uuid()).bind(new_task.block_id.as_str())
            .fetch_optional(&mut *tx).await?;
        if valid.is_none() {
            return Err(StorageError::Conflict(
                "retry node does not match the original worker dispatch".into(),
            ));
        }
    }

    let Some(source) = super::worker_invocations::source_on(&mut tx, old_task_id).await? else {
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

    sqlx::query("DELETE FROM worker_tasks WHERE id = $1")
        .bind(old_task_id)
        .execute(&mut *tx)
        .await?;

    super::worker_invocations::reserve_retry_on(&mut tx, &source, new_task, node_id).await?;

    sqlx::query("UPDATE task_instances SET state = 'scheduled', next_fire_at = $2, updated_at = NOW() WHERE id = $1")
        .bind(instance_id.into_uuid())
        .bind(fire_at)
        .execute(&mut *tx)
        .await?;
    Ok(())
    }.await;
        super::finish_transaction(tx, result).await
    }

    async fn reap_stale_worker_tasks(
        &self,
        stale_threshold: Duration,
    ) -> Result<u64, StorageError> {
        use super::workers::REAPER_BATCH_SIZE;
        use super::workers::insert_attempt_events;
        use super::workers::transition_event;

        let store = self;

        let threshold_secs = stale_threshold.as_secs_f64();
        let mut tx = store.pool.begin().await?;
        let rows: Vec<(Uuid, i64, Option<String>)> = sqlx::query_as(
        r"WITH stale AS (
              SELECT id, claim_epoch, worker_id FROM worker_tasks
              WHERE state = 'claimed' AND heartbeat_timeout_secs IS NULL AND NOT wait_for_callback
                -- A claimed row with no heartbeat yet ages from its claim
                -- time (a row with neither is reclaimable at once); a bare
                -- `heartbeat_at < cutoff` never matched NULL, so such rows
                -- were stranded forever on PG while SQLite reclaimed them.
                -- The per-claim lease (browser/mobile) wins over the default.
                AND (COALESCE(heartbeat_at, claimed_at) IS NULL
                     OR COALESCE(heartbeat_at, claimed_at)
                        < NOW() - make_interval(secs => COALESCE(lease_secs::double precision, $1::double precision)))
                -- Never blindly requeue a task whose side effect may already
                -- have happened: those go through the engine's
                -- ambiguous-effect resolution instead.
                AND NOT EXISTS (
                    SELECT 1 FROM effect_receipts er
                    WHERE er.id = worker_tasks.effect_id
                      AND er.state IN ('dispatched', 'unknown')
                )
              ORDER BY COALESCE(heartbeat_at, claimed_at) ASC NULLS FIRST
              LIMIT $2
              FOR UPDATE SKIP LOCKED
          )
          UPDATE worker_tasks wt
          SET state = 'pending', worker_id = NULL, claimed_at = NULL, heartbeat_at = NULL,
              lease_secs = NULL, claimed_runtime_kind = NULL
          FROM stale
          WHERE wt.id = stale.id
          RETURNING wt.id, stale.claim_epoch, stale.worker_id",
    )
    .bind(threshold_secs)
    .bind(REAPER_BATCH_SIZE)
    .fetch_all(&mut *tx)
    .await?;
        let events: Vec<_> = rows
            .iter()
            .map(|(id, epoch, worker)| {
                transition_event(
                    *id,
                    u64::try_from(*epoch).unwrap_or(0),
                    worker.clone(),
                    WorkerAttemptEventKind::Reclaimed,
                    Some("heartbeat lease expired".into()),
                )
            })
            .collect();
        insert_attempt_events(&mut tx, &events).await?;
        tx.commit().await?;
        Ok(rows.len() as u64)
    }

    async fn expire_timed_out_worker_tasks(&self) -> Result<u64, StorageError> {
        use super::workers::insert_attempt_events;
        use super::workers::transition_event;

        let store = self;

        let mut tx = store.pool.begin().await?;
        let rows: Vec<(Uuid, i64, Option<String>)> = sqlx::query_as(
            r"UPDATE worker_tasks
          SET state = 'failed',
              error_message = 'task timed out (timeout_ms exceeded)',
              error_retryable = false,
              completed_at = NOW()
          WHERE state IN ('pending', 'claimed')
            AND timeout_ms IS NOT NULL
            AND created_at + make_interval(secs => timeout_ms::double precision / 1000.0) < NOW()
          RETURNING id, claim_epoch, worker_id",
        )
        .fetch_all(&mut *tx)
        .await?;
        let events: Vec<_> = rows
            .iter()
            .map(|(id, epoch, worker)| {
                transition_event(
                    *id,
                    u64::try_from(*epoch).unwrap_or(0),
                    worker.clone(),
                    WorkerAttemptEventKind::TimedOut,
                    Some("timeout_ms exceeded".into()),
                )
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
        use super::workers::REAPER_BATCH_SIZE;

        let store = self;

        let rows = sqlx::query_as::<_, WorkerTaskRow>(concat!(
        "SELECT ",
        worker_task_columns!(),
        r" FROM worker_tasks
           WHERE state = 'claimed' AND heartbeat_timeout_secs IS NULL AND NOT wait_for_callback
             AND (COALESCE(heartbeat_at, claimed_at) IS NULL
                  OR COALESCE(heartbeat_at, claimed_at)
                     < NOW() - make_interval(secs => COALESCE(lease_secs::double precision, $1::double precision)))
           ORDER BY COALESCE(heartbeat_at, claimed_at) ASC NULLS FIRST
           LIMIT $2"
    ))
    .bind(default_lease.as_secs_f64())
    .bind(i64::from(limit).min(REAPER_BATCH_SIZE))
    .fetch_all(&store.pool)
    .await?;
        rows.into_iter().map(WorkerTaskRow::into_task).collect()
    }

    async fn list_timed_out_worker_tasks(
        &self,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        use super::rows::WorkerTaskRow;
        use super::rows::worker_task_columns;
        use super::workers::REAPER_BATCH_SIZE;
        use super::workers::workflow_deadline_live;
        let store = self;

        let rows = sqlx::query_as::<_, WorkerTaskRow>(concat!(
        "SELECT ",
        worker_task_columns!(),
        r" FROM worker_tasks
           WHERE state IN ('pending', 'claimed') AND (
              (timeout_ms IS NOT NULL AND EXTRACT(EPOCH FROM created_at) + timeout_ms::numeric / 1000 <= EXTRACT(EPOCH FROM clock_timestamp()))
              OR (state='claimed' AND heartbeat_timeout_secs IS NOT NULL AND NOT ", workflow_deadline_live!(), r"))
           ORDER BY created_at ASC
           LIMIT $1"
    ))
    .bind(i64::from(limit).min(REAPER_BATCH_SIZE))
    .fetch_all(&store.pool)
    .await?;
        rows.into_iter().map(WorkerTaskRow::into_task).collect()
    }

    async fn list_stranded_worker_dispatches(
        &self,
        created_before: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        use super::workers::REAPER_BATCH_SIZE;

        let store = self;

        let rows = sqlx::query_as::<_, WorkerTaskRow>(concat!(
            "SELECT ",
            worker_task_columns!(),
            r" FROM worker_tasks
           WHERE state = 'pending' AND awaiting_dispatch AND created_at < $1
           ORDER BY created_at ASC
           LIMIT $2"
        ))
        .bind(created_before)
        .bind(i64::from(limit).min(REAPER_BATCH_SIZE))
        .fetch_all(&store.pool)
        .await?;
        rows.into_iter().map(WorkerTaskRow::into_task).collect()
    }

    async fn finalize_stranded_worker_dispatch(
        &self,
        task_id: Uuid,
        attempt: u16,
        effect: Option<&crate::worker_invocation::WorkerDispatchEffect>,
        continuity_epoch: Option<u64>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let effect_id = effect.map(|proof| proof.effect_id);
        let attempt = i16::try_from(attempt)
            .map_err(|_| StorageError::Constraint("worker attempt out of range".into()))?;
        let instance:Option<Uuid>=sqlx::query_scalar("SELECT instance_id FROM worker_tasks WHERE id=$1 AND state='pending' AND awaiting_dispatch")
        .bind(task_id).fetch_optional(&store.pool).await?;
        let Some(instance) = instance else {
            return Ok(false);
        };
        let instance_id = orch8_types::ids::InstanceId::from_uuid(instance);
        let mut tx = store.pool.begin().await?;
        let result=async {
        if !super::worker_invocations::lock_source_on(&mut tx,instance_id).await? {return Ok(false)}
        let parent:Option<Uuid>=sqlx::query_scalar("SELECT id FROM task_instances WHERE id=$1 AND state='waiting' FOR UPDATE")
            .bind(instance).fetch_optional(&mut *tx).await?;
        if parent.is_none() {return Ok(false)}
        let held:Option<Option<Uuid>>=sqlx::query_scalar("SELECT effect_id FROM worker_tasks WHERE id=$1 AND instance_id=$2 AND attempt=$3 AND state='pending' AND awaiting_dispatch FOR UPDATE")
            .bind(task_id).bind(instance).bind(attempt).fetch_optional(&mut *tx).await?;
        let Some(existing)=held else {return Ok(false)};
        if existing.is_some() && existing != effect_id.map(orch8_types::continuity::EffectId::into_uuid) {return Ok(false)}
        let Some(source)=super::worker_invocations::recovery_source_on(&mut tx,task_id,effect,continuity_epoch).await? else {return Ok(false)};
        let epoch=source.continuity_epoch.map(i64::try_from).transpose().map_err(|_|StorageError::Constraint("worker epoch out of range".into()))?;
        let affected=sqlx::query("UPDATE worker_tasks SET effect_id=COALESCE(effect_id,$2),continuity_epoch=COALESCE(continuity_epoch,$3),awaiting_dispatch=FALSE WHERE id=$1 AND state='pending' AND awaiting_dispatch")
            .bind(task_id).bind(effect_id.map(orch8_types::continuity::EffectId::into_uuid)).bind(epoch).execute(&mut *tx).await?.rows_affected();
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
        let mut tx = store.pool.begin().await?;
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
        let mut tx = store.pool.begin().await?;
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
        let row=sqlx::query("SELECT id,task_id,tenant_id,instance_id,claim_epoch,worker_id,kind,record FROM worker_resolution_outcomes WHERE task_id=$1 AND ($2::text IS NULL OR tenant_id=$2) AND ($3::bigint IS NULL OR (claim_epoch=$3 AND worker_id=$4)) ORDER BY created_at DESC,id DESC LIMIT 1")
        .bind(task_id).bind(tenant.map(TenantId::as_str)).bind(epoch).bind(claim.map(|c|c.worker_id.as_str()))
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

        let store = self;

        // Delete all rows for (instance_id, block_id) regardless of state.
        // Two callers rely on this:
        //   1. Race cancellation — losing branch purges any task record.
        //   2. ForEach/Loop iteration reset — must purge `completed` rows so
        //      the next iteration's INSERT isn't blocked by the
        //      UNIQUE(instance_id, block_id) constraint on worker_tasks.
        let mut tx = store.pool.begin().await?;
        let rows: Vec<(Uuid, i64, Option<String>)> = sqlx::query_as("DELETE FROM worker_tasks WHERE instance_id = $1 AND block_id = $2 RETURNING id,claim_epoch,worker_id")
        .bind(instance_id)
        .bind(block_id)
        .fetch_all(&mut *tx)
        .await?;
        let events: Vec<_> = rows
            .iter()
            .map(|(id, epoch, worker)| {
                transition_event(
                    *id,
                    u64::try_from(*epoch).unwrap_or(0),
                    worker.clone(),
                    WorkerAttemptEventKind::Cancelled,
                    Some("workflow branch cancelled or reset".into()),
                )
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

        let store = self;

        if block_ids.is_empty() {
            return Ok(0);
        }
        let mut tx = store.pool.begin().await?;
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
        use super::workers::apply_worker_task_filter;

        let store = self;

        let mut qb = sqlx::QueryBuilder::new(concat!(
            "SELECT ",
            worker_task_columns!(),
            " FROM worker_tasks WHERE 1=1"
        ));
        apply_worker_task_filter(&mut qb, filter);
        if pagination.sort_ascending {
            qb.push(" ORDER BY created_at ASC, id ASC");
        } else {
            qb.push(" ORDER BY created_at DESC, id DESC");
        }
        qb.push(" LIMIT ")
            .push_bind(i64::from(pagination.limit.min(1001)));
        qb.push(" OFFSET ")
            .push_bind(i64::try_from(pagination.offset).unwrap_or(i64::MAX));

        let rows = qb
            .build_query_as::<WorkerTaskRow>()
            .fetch_all(&store.pool)
            .await?;

        rows.into_iter().map(WorkerTaskRow::into_task).collect()
    }

    async fn worker_task_stats(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        window_secs: Option<u32>,
    ) -> Result<orch8_types::worker_filter::WorkerTaskStats, StorageError> {
        let store = self;

        // Count by state + handler_name
        let mut qb = sqlx::QueryBuilder::new(
            "SELECT state, handler_name, COUNT(*) as cnt FROM worker_tasks WHERE TRUE",
        );
        if let Some(tid) = tenant_id {
            qb.push(" AND instance_id IN (SELECT id FROM task_instances WHERE tenant_id =")
                .push_bind(tid.as_str())
                .push(")");
        }
        if let Some(secs) = window_secs {
            // Terminal rows only count inside the window; live gauges always count.
            qb.push(" AND (state NOT IN ('completed', 'failed') OR completed_at >= NOW() - make_interval(secs => ")
            .push_bind(f64::from(secs))
            .push("))");
        }
        qb.push(" GROUP BY state, handler_name");
        let counts = qb
            .build_query_as::<(String, String, i64)>()
            .fetch_all(&store.pool)
            .await?;

        let mut by_state = std::collections::HashMap::<String, u64>::new();
        let mut by_handler =
            std::collections::HashMap::<String, std::collections::HashMap<String, u64>>::new();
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

        // Active workers
        let mut wqb = sqlx::QueryBuilder::new(
            "SELECT DISTINCT worker_id FROM worker_tasks WHERE state = 'claimed' AND worker_id IS NOT NULL",
        );
        if let Some(tid) = tenant_id {
            wqb.push(" AND instance_id IN (SELECT id FROM task_instances WHERE tenant_id =")
                .push_bind(tid.as_str())
                .push(")");
        }
        let workers = wqb
            .build_query_as::<(String,)>()
            .fetch_all(&store.pool)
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
        let store = self;

        let rows: Vec<(String, String, serde_json::Value, i16, i64)> = sqlx::query_as(
            r"SELECT ti.tenant_id, wt.handler_name, wt.requirements, ti.priority, COUNT(*)
          FROM worker_tasks wt
          JOIN task_instances ti ON ti.id = wt.instance_id
          WHERE wt.state = 'pending' AND NOT wt.awaiting_dispatch
            AND ti.state NOT IN ('completed', 'failed', 'cancelled')
          GROUP BY ti.tenant_id, wt.handler_name, wt.requirements, ti.priority
          ORDER BY COUNT(*) DESC
          LIMIT $1",
        )
        .bind(i64::from(limit))
        .fetch_all(&store.pool)
        .await?;
        rows.into_iter()
            .map(|(tenant_id, handler_name, requirements, priority, count)| {
                Ok(QueueDepthRow {
                    tenant_id,
                    handler_name,
                    requirements: serde_json::from_value(requirements)
                        .map_err(StorageError::Serialization)?,
                    priority: Priority::try_from(priority).unwrap_or_default(),
                    count: u64::try_from(count).unwrap_or(0),
                })
            })
            .collect()
    }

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
        let runtime_id = observation
            .runtime_id
            .map(orch8_types::continuity::RuntimeId::into_uuid);
        let shared_runtime = observation
            .shared_runtime
            .map(serde_json::to_value)
            .transpose()
            .map_err(StorageError::Serialization)?;
        let now = Utc::now();
        let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new(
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
                .push_bind(now)
                .push_bind(
                    observation
                        .available_poll_slots
                        .and_then(|slots| i32::try_from(slots).ok()),
                )
                .push_bind(transport)
                .push_bind(observation.all_queues)
                .push_bind(runtime_id)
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

        sqlx::query("DELETE FROM worker_route_observations WHERE session_id=$1 AND session_id<>''")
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
            Option<serde_json::Value>,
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
             WHERE tenant_id IN ('', $1) AND handler_name=$2 AND last_seen_at>=$4
               AND ((all_queues=false AND queue_name=$3) OR (all_queues=true AND queue_name=''))
             UNION ALL
             SELECT COALESCE(tenant_id, ''), worker_id, version, available_poll_slots,
                    last_seen_at, 0, 'legacy', '', CASE WHEN worker_id ~ '^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$'
                          THEN worker_id::uuid END, NULL::jsonb, false
             FROM worker_registrations
             WHERE COALESCE(tenant_id, '') IN ('', $1) AND handler_name=$2
               AND COALESCE(queue_name, '')=$3 AND last_seen_at>=$4
             ORDER BY last_seen_at DESC, tenant_id, worker_id, wildcard, transport, session_id
             LIMIT $5
         )
         SELECT recent.worker_id, recent.tenant_id='', recent.version, recent.available_poll_slots,
                COALESCE(recent.shared_runtime, runtime.record), recent.draining,
                recent.transport='http' AND recent.runtime_id IS NOT NULL
                    AND recent.shared_runtime IS NULL AND runtime.runtime_id IS NULL
         FROM recent
         LEFT JOIN runtime_capabilities runtime
           ON runtime.tenant_id=recent.tenant_id AND runtime.runtime_id=recent.runtime_id
           AND runtime.expires_at>$6 AND recent.tenant_id<>''
         ORDER BY recent.last_seen_at DESC, recent.tenant_id, recent.worker_id,
                  recent.wildcard, recent.transport, recent.session_id",
    )
    .bind(route.tenant.as_str())
    .bind(route.handler)
    .bind(route.queue.unwrap_or_default())
    .bind(route.seen_since)
    .bind(i64::from(route.limit))
    .bind(route.now)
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
                            .map(serde_json::from_value)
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
        let store = self;
        let reg = registration;

        sqlx::query(
        r"INSERT INTO worker_registrations
            (worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots)
          VALUES ($1,$2,$3,$4,$5,$6,$7)
          ON CONFLICT (worker_id, handler_name) DO UPDATE
          SET queue_name = EXCLUDED.queue_name,
              version = EXCLUDED.version,
              tenant_id = EXCLUDED.tenant_id,
              last_seen_at = EXCLUDED.last_seen_at,
              available_poll_slots = EXCLUDED.available_poll_slots
          WHERE COALESCE(worker_registrations.tenant_id, '') =
                COALESCE(EXCLUDED.tenant_id, '')",
    )
    .bind(&reg.worker_id)
    .bind(&reg.handler_name)
    .bind(&reg.queue_name)
    .bind(&reg.version)
    .bind(&reg.tenant_id)
    .bind(reg.last_seen_at)
    .bind(reg.available_poll_slots.and_then(|slots| i32::try_from(slots).ok()))
    .execute(&store.pool)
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
            chrono::DateTime<chrono::Utc>,
            Option<i32>,
        );

        let store = self;

        let rows: Vec<Row> = if let Some(secs) = seen_within_secs {
            sqlx::query_as(
            r"SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
              FROM (
                SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
                FROM worker_registrations
                UNION ALL
                SELECT worker_id, handler_name, NULLIF(queue_name, ''), version, NULLIF(tenant_id, ''), last_seen_at, available_poll_slots
                FROM worker_route_observations
             ) AS registrations
              WHERE last_seen_at >= NOW() - ($1::bigint * INTERVAL '1 second')
              ORDER BY last_seen_at DESC",
        )
        .bind(secs)
        .fetch_all(&store.pool)
        .await?
        } else {
            sqlx::query_as(
            r"SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
              FROM (
                SELECT worker_id, handler_name, queue_name, version, tenant_id, last_seen_at, available_poll_slots
                FROM worker_registrations
                UNION ALL
                SELECT worker_id, handler_name, NULLIF(queue_name, ''), version, NULLIF(tenant_id, ''), last_seen_at, available_poll_slots
                FROM worker_route_observations
             ) AS registrations
              ORDER BY last_seen_at DESC",
        )
        .fetch_all(&store.pool)
        .await?
        };
        Ok(rows
            .into_iter()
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
                    orch8_types::worker::WorkerRegistration {
                        worker_id,
                        handler_name,
                        queue_name,
                        version,
                        tenant_id,
                        last_seen_at,
                        available_poll_slots: available_poll_slots
                            .and_then(|slots| u32::try_from(slots).ok()),
                    }
                },
            )
            .collect())
    }

    async fn claimed_task_counts_by_worker(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<(String, i64)>, StorageError> {
        let store = self;

        let rows: Vec<(String, i64)> = if let Some(tenant_id) = tenant_id {
            sqlx::query_as(
                r"SELECT wt.worker_id, COUNT(*)
              FROM worker_tasks wt
              JOIN task_instances ti ON ti.id = wt.instance_id
              WHERE wt.state = 'claimed' AND wt.worker_id IS NOT NULL
                AND ti.tenant_id = $1
              GROUP BY wt.worker_id",
            )
            .bind(tenant_id.as_str())
            .fetch_all(&store.pool)
            .await?
        } else {
            sqlx::query_as(
                r"SELECT worker_id, COUNT(*) FROM worker_tasks
              WHERE state = 'claimed' AND worker_id IS NOT NULL
              GROUP BY worker_id",
            )
            .fetch_all(&store.pool)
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

        let store = self;

        bind_entry(insert_query(), entry)
            .execute(&store.pool)
            .await?;
        Ok(())
    }

    async fn list_webhook_outbox(
        &self,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        use super::webhook_outbox::row_to_entry;

        let store = self;

        let rows = sqlx::query(
        "SELECT id, url, event_type, instance_id, payload, attempts, last_error, created_at, delivery_id, status, next_attempt_at, claimed_at \
         FROM webhook_outbox WHERE status = 'parked' ORDER BY created_at DESC LIMIT $1",
    )
    .bind(i64::from(limit))
    .fetch_all(&store.pool)
    .await?;
        Ok(rows.iter().map(row_to_entry).collect())
    }

    async fn get_webhook_outbox(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        use super::webhook_outbox::row_to_entry;

        let store = self;

        let row = sqlx::query(
        "SELECT id, url, event_type, instance_id, payload, attempts, last_error, created_at, delivery_id, status, next_attempt_at, claimed_at \
         FROM webhook_outbox WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(&store.pool)
    .await?;
        Ok(row.as_ref().map(row_to_entry))
    }

    async fn parked_webhook_inventory_page(
        &self,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::ParkedWebhookSummary>, StorageError> {
        let store = self;

        let rows=sqlx::query(
        "SELECT id, url, event_type, instance_id, attempts, created_at, delivery_id
         FROM webhook_outbox WHERE status = 'parked' AND id >= COALESCE($1::uuid, '00000000-0000-0000-0000-000000000000'::uuid)
           AND ($1::uuid IS NULL OR id <> $1) ORDER BY id LIMIT $2",
    )
    .bind(after)
    .bind(i64::from(limit))
    .fetch_all(&store.pool)
    .await?;
        Ok(rows
            .iter()
            .map(|row| ParkedWebhookSummary {
                id: row.get("id"),
                instance_id: row.get("instance_id"),
                delivery_id: row.get("delivery_id"),
                created_at: row.get("created_at"),
                url: row.get("url"),
                event_type: row.get("event_type"),
                attempts: row.get("attempts"),
            })
            .collect())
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
         FROM webhook_outbox WHERE status = 'parked' AND delivery_id = $1
         ORDER BY created_at DESC, id DESC LIMIT $2",
    )
    .bind(delivery_id)
    .bind(i64::from(limit))
    .fetch_all(&store.pool)
    .await?;
        Ok(rows.iter().map(row_to_entry).collect())
    }

    async fn discard_parked_webhook_outbox(&self, id: Uuid) -> Result<bool, StorageError> {
        let store = self;

        let result = sqlx::query("DELETE FROM webhook_outbox WHERE id = $1 AND status = 'parked'")
            .bind(id)
            .execute(&store.pool)
            .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn delete_webhook_outbox(&self, id: Uuid) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("DELETE FROM webhook_outbox WHERE id = $1")
            .bind(id)
            .execute(&store.pool)
            .await?;
        Ok(())
    }

    async fn claim_due_webhook_outbox(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        use super::webhook_outbox::row_to_entry;

        let store = self;

        // Claim-and-mark in one statement: SKIP LOCKED lets multiple engine nodes
        // run drain loops without double-claiming a row.
        let rows = sqlx::query(
        "UPDATE webhook_outbox SET status = 'in_flight', claimed_at = $1 \
         WHERE id IN ( \
             SELECT id FROM webhook_outbox \
             WHERE status = 'pending' AND (next_attempt_at IS NULL OR next_attempt_at <= $1) \
             ORDER BY created_at LIMIT $2 \
             FOR UPDATE SKIP LOCKED \
         ) RETURNING id, url, event_type, instance_id, payload, attempts, last_error, created_at, delivery_id, status, next_attempt_at, claimed_at",
    )
    .bind(now)
    .bind(i64::from(limit))
    .fetch_all(&store.pool)
    .await?;
        Ok(rows.iter().map(row_to_entry).collect())
    }

    async fn claim_webhook_outbox_row(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let result = sqlx::query(
        "UPDATE webhook_outbox SET status = 'in_flight', claimed_at = $2 WHERE id = $1 AND status = 'pending'",
    )
    .bind(id)
    .bind(claimed_at)
    .execute(&store.pool)
    .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn fail_webhook_outbox_attempt(
        &self,
        id: Uuid,
        last_error: &str,
        next_attempt_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
            "UPDATE webhook_outbox \
         SET attempts = attempts + 1, last_error = $2, \
             status = CASE WHEN $3 IS NULL THEN 'parked' ELSE 'pending' END, \
             next_attempt_at = $3, claimed_at = NULL \
         WHERE id = $1",
        )
        .bind(id)
        .bind(last_error)
        .bind(next_attempt_at)
        .execute(&store.pool)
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
        let store = self;

        let result = sqlx::query(
            "UPDATE webhook_outbox \
         SET attempts = attempts + 1, last_error = $3, \
             status = CASE WHEN $4 IS NULL THEN 'parked' ELSE 'pending' END, \
             next_attempt_at = $4, claimed_at = NULL \
         WHERE id = $1 AND status = 'in_flight' AND claimed_at = $2",
        )
        .bind(id)
        .bind(claimed_at)
        .bind(last_error)
        .bind(next_attempt_at)
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn complete_webhook_outbox_claim(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let result = sqlx::query(
            "DELETE FROM webhook_outbox WHERE id = $1 AND status = 'in_flight' AND claimed_at = $2",
        )
        .bind(id)
        .bind(claimed_at)
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }

    async fn recover_stale_webhook_claims(
        &self,
        stale_before: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        let store = self;

        let result = sqlx::query(
            "UPDATE webhook_outbox SET status = 'pending', claimed_at = NULL \
         WHERE status = 'in_flight' AND claimed_at < $1",
        )
        .bind(stale_before)
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected())
    }

    async fn delete_parked_webhook_outbox_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        let store = self;

        // Bounded (D-02): after a long receiver outage the parked backlog can be
        // millions of rows; one unbounded DELETE outlives `statement_timeout`,
        // rolls back, and fails the same way every hourly tick. Batches are
        // served by the partial `idx_webhook_outbox_parked_created` (migration
        // 111) and capped per call; the next tick continues.
        super::bulk_delete_before(
            &store.pool,
            "DELETE FROM webhook_outbox WHERE ctid IN \
         (SELECT ctid FROM webhook_outbox \
          WHERE status = 'parked' AND created_at < $1 \
          ORDER BY created_at LIMIT $2)",
            cutoff,
        )
        .await
    }

    async fn record_webhook_attempt(
        &self,
        attempt: &orch8_types::webhook_delivery::WebhookDeliveryAttempt,
    ) -> Result<(), StorageError> {
        use super::webhook_deliveries::class_to_str;

        let store = self;

        sqlx::query(
            r"INSERT INTO webhook_delivery_attempts
            (id, delivery_id, url, event_type, instance_id, attempt_number,
             attempted_at, duration_ms, success, status_code, error_class,
             error_excerpt, signed)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
        )
        .bind(attempt.id)
        .bind(attempt.delivery_id)
        .bind(&attempt.url)
        .bind(&attempt.event_type)
        .bind(attempt.instance_id)
        .bind(attempt.attempt_number)
        .bind(attempt.attempted_at)
        .bind(attempt.duration_ms)
        .bind(attempt.success)
        .bind(attempt.status_code)
        .bind(class_to_str(attempt.error_class))
        .bind(&attempt.error_excerpt)
        .bind(attempt.signed)
        .execute(&store.pool)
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

        let store = self;

        // Aggregate per delivery; the final attempt's error class comes from a
        // lateral-style correlated subquery on the max attempt_number.
        let rows = sqlx::query(
            r"SELECT * FROM (SELECT
            a.delivery_id,
            MIN(a.url) AS url,
            MIN(a.event_type) AS event_type,
            MIN(a.instance_id::text)::uuid AS instance_id,
            COUNT(*) AS attempts,
            BOOL_OR(a.success) AS delivered,
            MIN(a.attempted_at) AS first_attempt_at,
            MAX(a.attempted_at) AS last_attempt_at,
            (SELECT b.error_class FROM webhook_delivery_attempts b
              WHERE b.delivery_id = a.delivery_id
              ORDER BY b.attempt_number DESC LIMIT 1) AS last_error_class
          FROM webhook_delivery_attempts a
          WHERE ($1::text IS NULL OR a.url = $1)
            AND ($2::text IS NULL OR a.event_type = $2)
          GROUP BY a.delivery_id
          HAVING ($3::bool IS NULL OR BOOL_OR(a.success) = $3)
            AND ($6::uuid IS NULL OR COUNT(CASE WHEN a.instance_id = $6 THEN 1 END) = COUNT(*))
          ) d
          -- Filter on the final attempt's class *before* LIMIT, so a page
          -- is never short (or empty) just because recent deliveries had a
          -- different class.
          WHERE ($5::text IS NULL OR d.last_error_class = $5)
            AND ($7::timestamptz IS NULL OR d.last_attempt_at >= $7)
            AND ($8::timestamptz IS NULL OR d.last_attempt_at < $8)
            AND ($9::timestamptz IS NULL OR (d.last_attempt_at, d.delivery_id) < ($9, $10::uuid))
          ORDER BY d.last_attempt_at DESC, d.delivery_id DESC
          LIMIT $4",
        )
        .bind(&filter.url)
        .bind(&filter.event_type)
        .bind(filter.delivered)
        .bind(i64::from(limit))
        .bind(class_to_str(filter.error_class))
        .bind(filter.instance_id)
        .bind(filter.last_attempt_from)
        .bind(filter.last_attempt_before)
        .bind(filter.after.map(|(time, _)| time))
        .bind(filter.after.map(|(_, id)| id))
        .fetch_all(&store.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            let summary = WebhookDeliverySummary {
                delivery_id: row.get("delivery_id"),
                url: row.get("url"),
                event_type: row.get("event_type"),
                instance_id: row.get("instance_id"),
                attempts: row.get("attempts"),
                delivered: row.get("delivered"),
                first_attempt_at: row.get("first_attempt_at"),
                last_attempt_at: row.get("last_attempt_at"),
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

        let store = self;

        let rows = sqlx::query(
            r"SELECT id, delivery_id, url, event_type, instance_id, attempt_number,
                 attempted_at, duration_ms, success, status_code, error_class,
                 error_excerpt, signed
          FROM webhook_delivery_attempts
          WHERE delivery_id = $1
          ORDER BY attempt_number ASC",
        )
        .bind(delivery_id)
        .fetch_all(&store.pool)
        .await?;
        Ok(rows.iter().map(row_to_attempt).collect())
    }

    async fn delete_webhook_attempts_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StorageError> {
        let store = self;

        // Bounded statements (L4-15) and a bounded call (D-02): the first sweep
        // after enabling or an outage can cover months of rows; one unbounded
        // DELETE would outlive statement_timeout, roll back, and fail the same
        // way every tick. Each call deletes a capped number of batches within a
        // time budget; the next tick continues.
        super::bulk_delete_before(
            &store.pool,
            "DELETE FROM webhook_delivery_attempts WHERE ctid IN \
         (SELECT ctid FROM webhook_delivery_attempts WHERE attempted_at < $1 LIMIT $2)",
            cutoff,
        )
        .await
    }

    async fn create_queue_routing_rule(
        &self,
        rule: &orch8_types::queue_routing::QueueRoutingRule,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query(
        r"INSERT INTO queue_routing_rules
            (id, tenant_id, handler_name, match_queue, queue_override, priority, enabled, created_at, updated_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
    )
    .bind(rule.id)
    .bind(&rule.tenant_id)
    .bind(&rule.handler_name)
    .bind(&rule.match_queue)
    .bind(&rule.queue_override)
    .bind(rule.priority)
    .bind(rule.enabled)
    .bind(rule.created_at)
    .bind(rule.updated_at)
    .execute(&store.pool)
    .await?;
        Ok(())
    }

    async fn list_queue_routing_rules(
        &self,
        tenant_id: Option<&TenantId>,
        handler_name: Option<&str>,
    ) -> Result<Vec<orch8_types::queue_routing::QueueRoutingRule>, StorageError> {
        use super::queue_routing::row_to_rule;

        let store = self;

        let mut qb = sqlx::QueryBuilder::new(
            r"SELECT id, tenant_id, handler_name, match_queue, queue_override, priority, enabled, created_at, updated_at
          FROM queue_routing_rules WHERE 1=1",
        );
        if let Some(t) = tenant_id {
            qb.push(" AND tenant_id=").push_bind(t.as_str().to_string());
        }
        if let Some(h) = handler_name {
            qb.push(" AND handler_name=").push_bind(h.to_string());
        }
        qb.push(" ORDER BY priority DESC, created_at ASC");
        let rows = qb.build().fetch_all(&store.pool).await?;
        Ok(rows.iter().map(row_to_rule).collect())
    }

    async fn get_queue_routing_rule(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::queue_routing::QueueRoutingRule>, StorageError> {
        use super::queue_routing::row_to_rule;

        let store = self;

        let row = sqlx::query(
        r"SELECT id, tenant_id, handler_name, match_queue, queue_override, priority, enabled, created_at, updated_at
          FROM queue_routing_rules WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(&store.pool)
    .await?;
        Ok(row.as_ref().map(row_to_rule))
    }

    async fn delete_queue_routing_rule(&self, id: Uuid) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("DELETE FROM queue_routing_rules WHERE id = $1")
            .bind(id)
            .execute(&store.pool)
            .await?;
        Ok(())
    }

    async fn enqueue_worker_command(
        &self,
        command: &orch8_types::worker::WorkerCommand,
    ) -> Result<(), StorageError> {
        let store = self;
        let cmd = command;

        sqlx::query(
            r"INSERT INTO worker_commands (id, worker_id, command, payload, created_at, tenant_id)
          VALUES ($1,$2,$3,$4,$5,$6)",
        )
        .bind(cmd.id)
        .bind(&cmd.worker_id)
        .bind(cmd.command.to_string())
        .bind(&cmd.payload)
        .bind(cmd.created_at)
        .bind(&cmd.tenant_id)
        .execute(&store.pool)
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
        let store = self;

        sqlx::query("DELETE FROM worker_commands WHERE id = $1")
            .bind(id)
            .execute(&store.pool)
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
        Ok(rows.iter().map(row_to_rollout).collect())
    }

    async fn stage_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
        min_version: &str,
    ) -> Result<orch8_types::worker::WorkerVersionRollout, StorageError> {
        use super::worker_version_pins::ROLLOUT_COLUMNS;
        use super::worker_version_pins::lock_admission_key;
        use super::worker_version_pins::row_to_rollout;

        let storage = self;

        let mut tx = storage.pool.begin().await?;
        lock_admission_key(&mut tx, tenant_id, handler_name, true).await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO worker_version_pins
            (tenant_id, handler_name, min_version, active, staged_min_version,
             rollout_revision, created_at, updated_at)
         VALUES ($1, $2, '', false, $3, $4, $5, $5)
         ON CONFLICT (tenant_id, handler_name) DO UPDATE
         SET staged_min_version = excluded.staged_min_version,
             rollout_revision = excluded.rollout_revision,
             updated_at = excluded.updated_at
         RETURNING {ROLLOUT_COLUMNS}",
        )))
        .bind(tenant_id)
        .bind(handler_name)
        .bind(min_version)
        .bind(uuid::Uuid::new_v4())
        .bind(chrono::Utc::now())
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(row_to_rollout(&row))
    }

    async fn change_worker_version_rollout(
        &self,
        tenant_id: &str,
        handler_name: &str,
        revision: uuid::Uuid,
        action: orch8_types::worker::WorkerVersionRolloutAction,
    ) -> Result<Option<orch8_types::worker::WorkerVersionRollout>, StorageError> {
        use super::worker_version_pins::ROLLOUT_COLUMNS;
        use super::worker_version_pins::lock_admission_key;
        use super::worker_version_pins::row_to_rollout;

        let storage = self;

        let mut tx = storage.pool.begin().await?;
        lock_admission_key(&mut tx, tenant_id, handler_name, true).await?;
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
                rollout_revision = $4, updated_at = $5
         WHERE tenant_id = $1 AND handler_name = $2 AND rollout_revision = $3
               AND {predicate}
         RETURNING {ROLLOUT_COLUMNS}",
        )))
        .bind(tenant_id)
        .bind(handler_name)
        .bind(revision)
        .bind(uuid::Uuid::new_v4())
        .bind(chrono::Utc::now())
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(row.as_ref().map(row_to_rollout))
    }

    async fn placement_queue_evidence(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
    ) -> Result<Vec<orch8_types::placement::PlacementQueueEvidence>, StorageError> {
        let storage = self;

        let rows: Vec<(String, Option<String>, i64, chrono::DateTime<chrono::Utc>)> =
            sqlx::query_as(
                "SELECT wt.handler_name, wt.queue_name, COUNT(*), MIN(wt.created_at)
         FROM worker_tasks wt JOIN task_instances ti ON ti.id = wt.instance_id
         WHERE ti.tenant_id = $1 AND wt.state = 'pending' AND NOT wt.awaiting_dispatch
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
                    oldest_pending_at,
                })
            })
            .collect()
    }

    async fn upsert_worker_version_pin(
        &self,
        pin: &orch8_types::worker::WorkerVersionPin,
    ) -> Result<(), StorageError> {
        use super::worker_version_pins::lock_admission_key;

        let store = self;

        let mut tx = store.pool.begin().await?;
        lock_admission_key(&mut tx, &pin.tenant_id, &pin.handler_name, true).await?;
        sqlx::query(
        r"INSERT INTO worker_version_pins (tenant_id, handler_name, min_version, created_at, updated_at)
          VALUES ($1,$2,$3,$4,$5)
          ON CONFLICT (tenant_id, handler_name)
          DO UPDATE SET min_version = EXCLUDED.min_version, updated_at = EXCLUDED.updated_at,
                        active = true, staged_min_version = NULL, previous_min_version = NULL,
                        can_rollback = false, rollout_revision = NULL",
    )
    .bind(&pin.tenant_id)
    .bind(&pin.handler_name)
    .bind(&pin.min_version)
    .bind(pin.created_at)
    .bind(pin.updated_at)
    .execute(&mut *tx)
    .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn get_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
    ) -> Result<Option<orch8_types::worker::WorkerVersionPin>, StorageError> {
        use super::worker_version_pins::row_to_pin;

        let store = self;

        let row = sqlx::query(
            r"SELECT tenant_id, handler_name, min_version, created_at, updated_at
          FROM worker_version_pins WHERE tenant_id = $1 AND handler_name = $2 AND active",
        )
        .bind(tenant_id)
        .bind(handler_name)
        .fetch_optional(&store.pool)
        .await?;
        Ok(row.as_ref().map(row_to_pin))
    }

    async fn list_worker_version_pins(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::worker::WorkerVersionPin>, StorageError> {
        use super::worker_version_pins::row_to_pin;

        let store = self;

        let mut qb = sqlx::QueryBuilder::new(
            r"SELECT tenant_id, handler_name, min_version, created_at, updated_at
          FROM worker_version_pins WHERE active",
        );
        if let Some(t) = tenant_id {
            qb.push(" AND tenant_id=").push_bind(t.to_string());
        }
        qb.push(" ORDER BY tenant_id, handler_name");
        let rows = qb.build().fetch_all(&store.pool).await?;
        Ok(rows.iter().map(row_to_pin).collect())
    }

    async fn delete_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
    ) -> Result<(), StorageError> {
        use super::worker_version_pins::lock_admission_key;

        let store = self;

        let mut tx = store.pool.begin().await?;
        lock_admission_key(&mut tx, tenant_id, handler_name, true).await?;
        sqlx::query("DELETE FROM worker_version_pins WHERE tenant_id = $1 AND handler_name = $2")
            .bind(tenant_id)
            .bind(handler_name)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn upsert_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
    ) -> Result<(), StorageError> {
        use super::queue_dispatch::mode_str;

        let store = self;
        let cfg = config;

        sqlx::query(
        r"INSERT INTO queue_dispatch (tenant_id, queue_name, mode, push_url, secret, created_at, updated_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7)
          ON CONFLICT (tenant_id, queue_name)
          DO UPDATE SET mode = EXCLUDED.mode, push_url = EXCLUDED.push_url, secret = EXCLUDED.secret, updated_at = EXCLUDED.updated_at",
    )
    .bind(&cfg.tenant_id)
    .bind(&cfg.queue_name)
    .bind(mode_str(cfg.mode))
    .bind(&cfg.push_url)
    .bind(&cfg.secret)
    .bind(cfg.created_at)
    .bind(cfg.updated_at)
    .execute(&store.pool)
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

        let store = self;
        let cfg = config;

        let row = sqlx::query(
        r"INSERT INTO queue_dispatch (tenant_id, queue_name, mode, push_url, secret, created_at, updated_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7)
          ON CONFLICT (tenant_id, queue_name)
          DO UPDATE SET mode = EXCLUDED.mode, push_url = EXCLUDED.push_url,
                        secret = CASE WHEN $8 THEN queue_dispatch.secret ELSE EXCLUDED.secret END,
                        updated_at = EXCLUDED.updated_at
          RETURNING tenant_id, queue_name, mode, push_url, secret, created_at, updated_at",
    )
    .bind(&cfg.tenant_id)
    .bind(&cfg.queue_name)
    .bind(mode_str(cfg.mode))
    .bind(&cfg.push_url)
    .bind(&cfg.secret)
    .bind(cfg.created_at)
    .bind(cfg.updated_at)
    .bind(preserve_secret)
    .fetch_one(&store.pool)
    .await?;
        row_to_config(&row, true)
    }

    async fn get_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        use super::queue_dispatch::row_to_config;

        let store = self;

        let row = sqlx::query(
            r"SELECT tenant_id, queue_name, mode, push_url, secret, created_at, updated_at
          FROM queue_dispatch WHERE tenant_id = $1 AND queue_name = $2",
        )
        .bind(tenant_id)
        .bind(queue_name)
        .fetch_optional(&store.pool)
        .await?;
        row.as_ref().map(|r| row_to_config(r, true)).transpose()
    }

    async fn get_queue_dispatch_metadata(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        use super::queue_dispatch::row_to_config;

        let store = self;

        let row = sqlx::query(
            "SELECT tenant_id, queue_name, mode, push_url, created_at, updated_at
         FROM queue_dispatch WHERE tenant_id = $1 AND queue_name = $2",
        )
        .bind(tenant_id)
        .bind(queue_name)
        .fetch_optional(&store.pool)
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

        let store = self;

        let row = sqlx::query(
            "SELECT tenant_id, queue_name, mode, push_url, created_at, updated_at, revision
         FROM queue_dispatch WHERE tenant_id = $1 AND queue_name = $2",
        )
        .bind(tenant_id)
        .bind(queue_name)
        .fetch_optional(&store.pool)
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

        let store = self;
        let cfg = config;
        let revision = expected_revision;

        let row = if let Some(revision) = revision {
            sqlx::query(
                "UPDATE queue_dispatch
             SET mode = $3, push_url = $4, secret = CASE WHEN $7 THEN secret ELSE $5 END,
                 updated_at = $6
             WHERE tenant_id = $1 AND queue_name = $2 AND revision = $8
             RETURNING tenant_id, queue_name, mode, push_url, created_at, updated_at",
            )
            .bind(&cfg.tenant_id)
            .bind(&cfg.queue_name)
            .bind(mode_str(cfg.mode))
            .bind(&cfg.push_url)
            .bind(&cfg.secret)
            .bind(cfg.updated_at)
            .bind(preserve_secret)
            .bind(revision)
            .fetch_optional(&store.pool)
            .await?
        } else {
            sqlx::query(
            "INSERT INTO queue_dispatch (tenant_id, queue_name, mode, push_url, secret, created_at, updated_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7)
             ON CONFLICT (tenant_id, queue_name) DO NOTHING
             RETURNING tenant_id, queue_name, mode, push_url, created_at, updated_at",
        )
        .bind(&cfg.tenant_id)
        .bind(&cfg.queue_name)
        .bind(mode_str(cfg.mode))
        .bind(&cfg.push_url)
        .bind(&cfg.secret)
        .bind(cfg.created_at)
        .bind(cfg.updated_at)
        .fetch_optional(&store.pool)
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
        let store = self;
        let revision = expected_revision;

        let result = sqlx::query(
            "DELETE FROM queue_dispatch WHERE tenant_id = $1 AND queue_name = $2 AND revision = $3",
        )
        .bind(tenant_id)
        .bind(queue_name)
        .bind(revision)
        .execute(&store.pool)
        .await?;
        Ok(result.rows_affected() != 0)
    }

    async fn list_queue_dispatch(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        use super::queue_dispatch::row_to_config;

        let store = self;

        let mut qb = sqlx::QueryBuilder::new(
            r"SELECT tenant_id, queue_name, mode, push_url, created_at, updated_at
          FROM queue_dispatch WHERE 1=1",
        );
        if let Some(t) = tenant_id {
            qb.push(" AND tenant_id=").push_bind(t.to_string());
        }
        qb.push(" ORDER BY tenant_id, queue_name");
        let rows = qb.build().fetch_all(&store.pool).await?;
        rows.iter().map(|r| row_to_config(r, false)).collect()
    }

    async fn delete_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<(), StorageError> {
        let store = self;

        sqlx::query("DELETE FROM queue_dispatch WHERE tenant_id = $1 AND queue_name = $2")
            .bind(tenant_id)
            .bind(queue_name)
            .execute(&store.pool)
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

        let store = self;

        let mut tx = store.pool.begin().await?;
        append_on(&mut tx, instance_id, block_id, entries).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn list_step_logs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::step_log::StepLog>, StorageError> {
        let store = self;

        let rows = sqlx::query(
            r"SELECT block_id, ts, level, message FROM step_logs
          WHERE instance_id = $1 ORDER BY ts ASC",
        )
        .bind(instance_id.into_uuid())
        .fetch_all(&store.pool)
        .await?;
        Ok(rows
            .iter()
            .map(|row| StepLog {
                block_id: row.get("block_id"),
                ts: row.get("ts"),
                level: row.get("level"),
                message: row.get("message"),
            })
            .collect())
    }
}
