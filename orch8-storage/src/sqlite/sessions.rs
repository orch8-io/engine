#[cfg(test)]
mod tests {
    use crate::AdminStore as _;
    use crate::sqlite::SqliteStorage;
    use chrono::Utc;
    use orch8_types::error::StorageError;
    use orch8_types::ids::*;
    use orch8_types::session::Session;
    use orch8_types::session::SessionState;
    use uuid::Uuid;

    #[tokio::test]
    async fn unknown_persisted_state_is_not_treated_as_active() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = Utc::now();
        let session = Session {
            id: Uuid::now_v7(),
            tenant_id: TenantId::unchecked("tenant"),
            session_key: "key".into(),
            data: serde_json::json!({}),
            state: SessionState::Active,
            created_at: now,
            updated_at: now,
            expires_at: None,
        };
        storage.create_session(&session).await.unwrap();
        sqlx::query("UPDATE sessions SET state = 'future-terminal' WHERE id = ?1")
            .bind(session.id.to_string())
            .execute(storage.pool())
            .await
            .unwrap();

        for result in [
            storage.get_session(session.id).await,
            storage
                .get_session_by_key(&session.tenant_id, &session.session_key)
                .await,
        ] {
            assert!(matches!(
                result,
                Err(StorageError::Query(message)) if message.contains("future-terminal")
            ));
        }
    }
}
