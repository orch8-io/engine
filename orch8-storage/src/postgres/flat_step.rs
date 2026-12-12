use super::PostgresStorage;
use crate::flat_step::{FlatFinish, FlatFinished, FlatPrepare, FlatPrepared, FlatRun, fingerprint};
use async_trait::async_trait;
use orch8_types::error::StorageError;
use serde_json::{Value, json};
use sqlx::{PgConnection, Postgres, pool::PoolConnection};

struct Run {
    connection: Option<PoolConnection<Postgres>>,
    pool: sqlx::PgPool,
}

pub(super) async fn begin(store: &PostgresStorage) -> Result<Box<dyn FlatRun>, StorageError> {
    Ok(Box::new(Run {
        connection: Some(store.pool.acquire().await?),
        pool: store.pool.clone(),
    }))
}

impl Run {
    async fn query(&mut self, sql: &'static str, value: &Value) -> Result<Value, StorageError> {
        for retry in 0..2 {
            let connection: &mut PgConnection = self
                .connection
                .as_mut()
                .ok_or_else(|| StorageError::Connection("flat connection unavailable".into()))?;
            let result = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .bind(value)
                .fetch_one(connection)
                .await;
            match result {
                Ok(value) => return Ok(value),
                Err(error) => {
                    let error = StorageError::from(error);
                    if retry == 1 || !error.is_transient() {
                        return Err(error);
                    }
                    // Reuse the same logical operation after an uncertain response.
                    // A broken connection must not pin a pool slot on reconnect.
                    if let Some(mut connection) = self.connection.take() {
                        connection.close_on_drop();
                    }
                    self.connection = Some(self.pool.acquire().await?);
                }
            }
        }
        unreachable!()
    }
}

#[async_trait]
impl FlatRun for Run {
    async fn prepare(&mut self, command: &FlatPrepare) -> Result<FlatPrepared, StorageError> {
        self.prepare_encoded(command, &fingerprint("flat.prepare.v1", command)?)
            .await
    }
    async fn finish(&mut self, command: &FlatFinish) -> Result<FlatFinished, StorageError> {
        self.finish_encoded(command, &fingerprint("flat.finish.v1", command)?)
            .await
    }
    async fn prepare_encoded(
        &mut self,
        command: &FlatPrepare,
        fingerprint: &str,
    ) -> Result<FlatPrepared, StorageError> {
        if command.sentinel.instance_id != command.instance_id
            || command.sentinel.attempt != 0
            || command.sentinel.output_ref.as_deref() != Some("__in_progress__")
            || command.run_id.is_empty()
        {
            return Err(StorageError::Constraint(
                "invalid fused preparation scope".into(),
            ));
        }
        let mut value = serde_json::to_value(command)?;
        value["fingerprint"] = json!(fingerprint);
        let result = self
            .query("SELECT orch8_prepare_flat_step($1)", &value)
            .await?;
        match result["status"].as_str() {
            Some("ready") => {
                let context = super::json_encoding::decode_context(result["context"].clone())?;
                Ok(FlatPrepared::Ready(Box::new(context)))
            }
            Some("completed") => Ok(FlatPrepared::Completed),
            Some("unsupported") => Ok(FlatPrepared::Unsupported),
            Some("lost") => Ok(FlatPrepared::Lost),
            _ => Err(StorageError::Constraint(
                "invalid flat preparation result".into(),
            )),
        }
    }
    async fn finish_encoded(
        &mut self,
        command: &FlatFinish,
        fingerprint: &str,
    ) -> Result<FlatFinished, StorageError> {
        if command.output.instance_id != command.instance_id
            || command.output.id != command.operation_id
            || command.output.attempt != 0
            || command.output.output_ref.is_some()
            || command.output.output_size > i32::MAX as u32
            || command.run_id.is_empty()
        {
            return Err(StorageError::Constraint(
                "invalid fused completion scope".into(),
            ));
        }
        let mut value = serde_json::to_value(command)?;
        let encoded = super::json_encoding::encode(&command.output.output)?;
        value["output"]["output"] = encoded.value;
        value["output_encoding"] = json!(encoded.encoding);
        value["fingerprint"] = json!(fingerprint);
        let result = self
            .query("SELECT orch8_finish_flat_step($1)", &value)
            .await?;
        if result["status"] == "lost" {
            return Err(StorageError::Conflict(
                "flat step execution claim changed".into(),
            ));
        }
        serde_json::from_value(result).map_err(Into::into)
    }
}
