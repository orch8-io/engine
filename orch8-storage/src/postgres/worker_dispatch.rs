//! Queue publication and native suspension share the dispatch fence transaction.

use crate::worker_invocation::WorkerDispatchFence;
use crate::worker_invocation::WorkerDispatchTarget;
use crate::worker_invocation::flat_stamp_matches;
use orch8_types::continuity::ContinuityExecution;
use orch8_types::error::StorageError;
use orch8_types::worker::WorkerTask;
use sqlx::Row;
use uuid::Uuid;

pub(super) async fn owner(
    conn: &mut sqlx::PgConnection,
    task: &WorkerTask,
    fence: &WorkerDispatchFence,
) -> Result<Option<ContinuityExecution>, StorageError> {
    let value: Option<serde_json::Value> = if let Some(scope) = &fence.continuity {
        sqlx::query_scalar("SELECT record FROM continuity_executions WHERE tenant_id=$1 AND continuity_id=$2 AND epoch=$3 AND owner_runtime_id=$4 AND state='owned' FOR UPDATE")
            .bind(fence.tenant_id.as_str()).bind(scope.continuity_id.into_uuid())
            .bind(i64::try_from(scope.epoch).map_err(|_|StorageError::Constraint("worker epoch out of range".into()))?).bind(scope.owner_runtime_id.into_uuid()).fetch_optional(conn).await?
    } else {
        sqlx::query_scalar("SELECT record FROM continuity_executions WHERE tenant_id=$1 AND record->>'current_instance_id'=$2")
            .bind(fence.tenant_id.as_str()).bind(task.instance_id.to_string()).fetch_optional(conn).await?
    };
    value
        .map(serde_json::from_value)
        .transpose()
        .map_err(StorageError::Serialization)
}

pub(super) async fn publish(
    conn: &mut sqlx::PgConnection,
    task: &WorkerTask,
    fence: &WorkerDispatchFence,
) -> Result<Option<Uuid>, StorageError> {
    if !suspend_native_on(conn, task, fence).await? {
        return Ok(None);
    }
    let Some(row) = super::workers::insert_task_query(task, false)?
        .fetch_optional(&mut *conn)
        .await?
    else {
        return Ok(None);
    };
    let id: Uuid = row.get("id");
    if id != task.id
        && super::worker_invocations::get_on(conn, &fence.tenant_id, id)
            .await?
            .is_none()
    {
        return Ok(None);
    }
    super::worker_invocations::capture(conn, id, Some(fence.expected_target())).await?;
    let binding = super::worker_invocations::get_on(conn, &fence.tenant_id, id).await?;
    Ok(binding
        .filter(|binding| {
            fence.matches(binding)
                && binding.instance_id == task.instance_id
                && binding.block_id == task.block_id
                && binding.handler_name == task.handler_name
                && binding.attempt == task.attempt
        })
        .map(|_| id))
}

pub(super) async fn suspend_native_on(
    conn: &mut sqlx::PgConnection,
    task: &WorkerTask,
    fence: &WorkerDispatchFence,
) -> Result<bool, StorageError> {
    super::portable_effects::lock_instance_on(conn, &fence.tenant_id, task.instance_id).await?;
    let current = owner(conn, task, fence).await?;
    if !fence.owner_matches(task.instance_id, current.as_ref()) {
        return Ok(false);
    }
    let parent=sqlx::query("SELECT COALESCE((context->'runtime'->>'dry_run')::boolean,false) AS dry_run, context->'runtime'->>'current_step' AS current_step,context->'runtime'->>'current_step_started_at' AS step_started_at FROM task_instances WHERE id=$1 AND tenant_id=$2 AND sequence_id=$3 AND state='running' AND claimed_at=$4 AND context->'runtime'->>'run_id'=$5 FOR UPDATE")
        .bind(task.instance_id.into_uuid()).bind(fence.tenant_id.as_str()).bind(fence.sequence_id.into_uuid()).bind(fence.claim_token).bind(&fence.run_id).fetch_optional(&mut *conn).await?;
    let Some(parent) = parent else {
        return Ok(false);
    };
    if parent.get::<bool, _>("dry_run") != fence.dry_run {
        return Ok(false);
    }
    let frozen:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM physical_instance_retirements WHERE instance_id=$1) OR EXISTS(SELECT 1 FROM capsule_source_cuts WHERE source_instance_id=$1 AND state IN ('captured','sealed'))")
        .bind(task.instance_id.into_uuid()).fetch_one(&mut *conn).await?;
    if frozen {
        return Ok(false);
    }
    match &fence.target {
        WorkerDispatchTarget::Tree {
            node_id,
            activation_id,
        } => {
            let node:Option<Uuid>=sqlx::query_scalar("SELECT id FROM execution_tree WHERE id=$1 AND instance_id=$2 AND block_id=$3 AND activation_id=$4 AND state IN ('pending','running','waiting') FOR UPDATE")
                .bind(node_id.into_uuid()).bind(task.instance_id.into_uuid()).bind(task.block_id.as_str()).bind(activation_id).fetch_optional(&mut *conn).await?;
            if node.is_none() {
                return Ok(false);
            }
            sqlx::query("UPDATE execution_tree SET state='waiting' WHERE id=$1")
                .bind(node_id.into_uuid())
                .execute(&mut *conn)
                .await?;
        }
        WorkerDispatchTarget::Flat { step_started_at } => {
            let tree: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM execution_tree WHERE instance_id=$1)",
            )
            .bind(task.instance_id.into_uuid())
            .fetch_one(&mut *conn)
            .await?;
            let step: Option<String> = parent.get("current_step");
            let started: Option<String> = parent.get("step_started_at");
            if tree
                || !flat_stamp_matches(
                    step.as_deref(),
                    started.as_deref(),
                    &task.block_id,
                    *step_started_at,
                )
            {
                return Ok(false);
            }
            sqlx::query("UPDATE task_instances SET context=jsonb_set(jsonb_set(context,'{runtime,current_step}',to_jsonb($2::text),true),'{runtime,current_step_started_at}',to_jsonb($3::text),true) WHERE id=$1")
                .bind(task.instance_id.into_uuid()).bind(task.block_id.as_str()).bind(step_started_at.to_rfc3339()).execute(&mut *conn).await?;
        }
    }
    Ok(true)
}
