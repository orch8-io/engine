//! Indexed durable deadline projection and transaction helpers.

use orch8_types::deadline::DeadlineKind;
use orch8_types::deadline::DeadlineRegistration;
use orch8_types::error::StorageError;
use orch8_types::ids::InstanceId;

pub(super) async fn clear_on(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    id: InstanceId,
) -> Result<(), StorageError> {
    replace_on(tx, id, &[]).await
}

pub(super) async fn replace_on(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    id: InstanceId,
    registrations: &[DeadlineRegistration],
) -> Result<(), StorageError> {
    if registrations.len() > 4096
        || registrations.iter().any(|r| {
            r.activation_id.len() > 512 || r.run_id.as_ref().is_some_and(|v| v.len() > 512)
        })
    {
        return Err(StorageError::Constraint(
            "deadline registrations exceed bounds".into(),
        ));
    }
    sqlx::query("DELETE FROM instance_deadlines WHERE instance_id=?1")
        .bind(id.to_string())
        .execute(&mut **tx)
        .await?;
    for registration in registrations {
        let kind = match registration.kind {
            DeadlineKind::Sla => "sla",
            DeadlineKind::HumanInput => "human_input",
        };
        let due_at = registration.due_at;
        sqlx::query("INSERT INTO instance_deadlines(instance_id,activation_id,kind,due_at,record) VALUES(?1,?2,?3,?4,?5)")
            .bind(id.to_string()).bind(&registration.activation_id).bind(kind).bind(super::helpers::ts(due_at)).bind(serde_json::to_string(registration)?).execute(&mut **tx).await?;
    }
    let due_at = registrations.iter().map(|r| r.due_at).min();
    sqlx::query("UPDATE task_instances SET deadline_at=?2 WHERE id=?1 AND deadline_at IS NOT ?2")
        .bind(id.to_string())
        .bind(due_at.map(super::helpers::ts))
        .execute(&mut **tx)
        .await?;
    Ok(())
}
