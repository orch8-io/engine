use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use chrono::Utc;
use sha2::{Digest, Sha256};
use tracing::{Instrument, info, warn};
use uuid::Uuid;

use orch8_storage::StorageBackend;
use orch8_types::error::StepError;
use orch8_types::ids::{BlockId, InstanceId, TenantId};
use orch8_types::output::BlockOutput;

use crate::error::EngineError;
use crate::handlers::{HandlerRegistry, StepContext};

/// Parameters for step execution, bundled to avoid too many function arguments.
pub struct StepExecParams {
    /// Original scheduler lease, independent of context/heartbeat timestamps.
    /// None is reserved for explicit unclaimed uses of the public step helpers.
    pub claim_token: Option<chrono::DateTime<Utc>>,
    pub instance_id: InstanceId,
    pub tenant_id: TenantId,
    pub block_id: BlockId,
    pub handler_name: String,
    pub params: serde_json::Value,
    pub context: orch8_types::context::ExecutionContext,
    pub attempt: u32,
    pub timeout: Option<Duration>,
    /// If > 0, outputs exceeding this byte size are externalized.
    pub externalize_threshold: u32,
    /// Cloned from `StepDef::wait_for_input` so the `human_review` handler
    /// can surface the resolved choice list in its notification payload.
    pub wait_for_input: Option<orch8_types::sequence::HumanInputDef>,
    /// Resolved cache key from `StepDef::cache_key`. If set, step output is
    /// cached in instance KV state under this key. On subsequent executions,
    /// the cached value is returned without running the handler.
    pub cache_key: Option<String>,
    /// Optional JSON Schema to validate handler output against.
    pub output_schema: Option<serde_json::Value>,
}

/// Count JSON-serialized bytes without allocating a throw-away buffer.
fn json_byte_size(value: &serde_json::Value) -> Result<usize, serde_json::Error> {
    use std::io::{self, Write};
    struct Counter(usize);
    impl Write for Counter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(0);
    serde_json::to_writer(&mut counter, value)?;
    Ok(counter.0)
}

/// Maximum entries in the compiled-schema cache. Schemas per deployment are
/// few (one per step declaring `output_schema`), so a small cap suffices. On
/// overflow the cache is cleared entirely: eviction only costs a one-off
/// recompilation on next use, never a correctness change.
const SCHEMA_CACHE_CAP: usize = 256;

/// Process-local cache of compiled JSON Schema validators, keyed by the
/// SHA-256 digest of the canonical schema serialization (same idiom as
/// `optimizer::source_hash`). `jsonschema::Validator` is `Send + Sync`, so a
/// single `Arc<Validator>` is safely shared across threads.
static SCHEMA_CACHE: OnceLock<Mutex<HashMap<[u8; 32], Arc<jsonschema::Validator>>>> =
    OnceLock::new();

fn schema_cache() -> &'static Mutex<HashMap<[u8; 32], Arc<jsonschema::Validator>>> {
    SCHEMA_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn schema_cache_key(schema: &serde_json::Value) -> Option<[u8; 32]> {
    let canonical = orch8_publisher::manifest::canonical_json(schema).ok()?;
    Some(Sha256::digest(canonical.as_bytes()).into())
}

/// Compile `schema` with `jsonschema::validator_for` defaults, reusing a
/// cached validator when the same schema was compiled before. Uses a
/// get-then-compute-then-insert pattern so the lock is never held across
/// compilation; two threads may compile the same schema concurrently in a
/// rare race, which is harmless (both results are equivalent, last insert
/// wins). Falls back to an uncached compile if canonicalization fails.
pub(crate) fn compiled_schema_validator(
    schema: &serde_json::Value,
) -> Result<Arc<jsonschema::Validator>, jsonschema::ValidationError<'static>> {
    let Some(key) = schema_cache_key(schema) else {
        return jsonschema::validator_for(schema).map(Arc::new);
    };
    let cache = schema_cache();
    if let Some(v) = cache.lock().expect("schema cache poisoned").get(&key) {
        return Ok(Arc::clone(v));
    }
    let validator = Arc::new(jsonschema::validator_for(schema)?);
    let mut cache = cache.lock().expect("schema cache poisoned");
    if cache.len() >= SCHEMA_CACHE_CAP {
        cache.clear();
    }
    cache.insert(key, Arc::clone(&validator));
    Ok(validator)
}

fn validate_output_schema(
    output_schema: Option<&serde_json::Value>,
    output: &serde_json::Value,
    instance_id: InstanceId,
    block_id: &BlockId,
) -> Result<(), EngineError> {
    let Some(schema) = output_schema else {
        return Ok(());
    };
    let validator = match compiled_schema_validator(schema) {
        Ok(v) => v,
        Err(e) => {
            return Err(EngineError::StepFailed {
                instance_id,
                block_id: block_id.clone(),
                message: format!("output_schema is not a valid JSON Schema: {e}"),
                retryable: false,
                details: None,
            });
        }
    };
    if let Some(message) = crate::output_schema::violation(&validator, output) {
        Err(EngineError::StepFailed {
            instance_id,
            block_id: block_id.clone(),
            message,
            retryable: false,
            details: None,
        })
    } else {
        Ok(())
    }
}

/// Selects which persistence steps [`run_step_core`] performs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepMode {
    /// Never persist block outputs — the caller saves the returned
    /// `BlockOutput` itself (typically combined with a state transition).
    Dry,
    /// Persist the synthesized `BlockOutput` on cache hits and the real
    /// output on success.
    Live,
}

/// Append an output only for its original running owner, when claimed.
pub(crate) async fn persist_output(
    storage: &dyn StorageBackend,
    output: &BlockOutput,
    claim_token: Option<chrono::DateTime<Utc>>,
) -> Result<(), EngineError> {
    if let Some(token) = claim_token {
        if !storage.save_block_output_claimed(output, token).await? {
            return Err(EngineError::ClaimLost {
                instance_id: output.instance_id,
            });
        }
    } else {
        storage.save_block_output(output).await?;
    }
    Ok(())
}

/// Execute a step without persisting the output — returns the `BlockOutput` for
/// the caller to save (typically combined with a state transition in one transaction).
pub async fn execute_step_dry(
    storage: &Arc<dyn StorageBackend>,
    handlers: &HandlerRegistry,
    exec: StepExecParams,
) -> Result<BlockOutput, EngineError> {
    run_step_core(storage, handlers, exec, StepMode::Dry).await
}

/// Execute a step with memoization: check if output already exists (idempotency),
/// invoke the handler if not, persist the result.
pub async fn execute_step(
    storage: &Arc<dyn StorageBackend>,
    handlers: &HandlerRegistry,
    exec: StepExecParams,
) -> Result<serde_json::Value, EngineError> {
    run_step_core(storage, handlers, exec, StepMode::Live)
        .await
        .map(|block_output| block_output.output)
}

/// Shared body of [`execute_step_dry`] and [`execute_step`]. `mode` selects the
/// two persistence points where the two paths differ; everything else —
/// memoization, caching, effect guard, timeout, externalization, error mapping,
/// and the `orch8.step` span — is identical.
#[allow(clippy::too_many_lines)]
async fn run_step_core(
    storage: &Arc<dyn StorageBackend>,
    handlers: &HandlerRegistry,
    exec: StepExecParams,
    mode: StepMode,
) -> Result<BlockOutput, EngineError> {
    let claim_token = exec.claim_token;
    let selection = handlers
        .resolve_contextual(super::HandlerLookup {
            storage,
            instance_id: exec.instance_id,
            tenant_id: &exec.tenant_id,
            claim_token,
            name: &exec.handler_name,
        })
        .await?;
    let memoized = if exec.attempt > 0 {
        if let Some(token) = claim_token {
            match storage
                .get_block_output_claimed(exec.instance_id, &exec.tenant_id, &exec.block_id, token)
                .await?
            {
                orch8_storage::ClaimedRead::Lost => {
                    return Err(EngineError::ClaimLost {
                        instance_id: exec.instance_id,
                    });
                }
                orch8_storage::ClaimedRead::Value(output) => output,
            }
        } else {
            storage
                .get_block_output(exec.instance_id, &exec.block_id)
                .await?
        }
    } else {
        None
    };
    // Memoization: if output already exists for this block+attempt, return it.
    // Skip the lookup on attempt 0 — no prior output can exist for a fresh block.
    if let Some(existing) = memoized
        // The in-progress sentinel now carries the real attempt number, so it
        // could falsely match the memoization check below — but it is NOT a
        // real output. Skip it so a crashed-mid-step block re-executes rather
        // than returning the sentinel as a cached result.
        && existing.output_ref.as_deref()
            != Some(crate::handlers::param_resolve::IN_PROGRESS_SENTINEL)
    {
        // Ref#4: attempts past i16::MAX can no longer be represented in
        // the block_outputs.attempt column. Refuse to memoize rather than
        // clamping — a clamp would make every retry past 32 767 collide
        // against the same row and silently replay a stale output.
        let matches_memoized = u16::try_from(exec.attempt).is_ok_and(|a| existing.attempt == a);
        if matches_memoized {
            info!(
                instance_id = %exec.instance_id,
                block_id = %exec.block_id,
                "step already executed (memoized), returning cached output"
            );
            return Ok(existing);
        }
    }

    // Step output caching: if a cache_key is set and a cached value exists
    // in instance KV state, return it without running the handler.
    if let Some(ref cache_key) = exec.cache_key {
        let prefixed_key = format!("_cache:{cache_key}");
        let cached = if let Some(token) = claim_token {
            match async {
                storage
                    .resources()?
                    .get_instance_kv_claimed(
                        exec.instance_id,
                        &exec.tenant_id,
                        &prefixed_key,
                        token,
                    )
                    .await
            }
            .await?
            {
                orch8_storage::ClaimedRead::Lost => {
                    return Err(EngineError::ClaimLost {
                        instance_id: exec.instance_id,
                    });
                }
                orch8_storage::ClaimedRead::Value(value) => value,
            }
        } else {
            async {
                storage
                    .resources()?
                    .get_instance_kv(exec.instance_id, &prefixed_key)
                    .await
            }
            .await
            .ok()
            .flatten()
        };
        if let Some(cached) = cached {
            info!(
                instance_id = %exec.instance_id,
                block_id = %exec.block_id,
                cache_key = %cache_key,
                "step output served from cache"
            );
            let output_size =
                u32::try_from(json_byte_size(&cached).unwrap_or(0)).unwrap_or(u32::MAX);
            let block_output = BlockOutput {
                id: Uuid::now_v7(),
                instance_id: exec.instance_id,
                block_id: exec.block_id,
                output: cached,
                output_ref: None,
                output_size,
                attempt: u16::try_from(exec.attempt).unwrap_or(u16::MAX),
                created_at: Utc::now(),
            };
            // Mode branch: live persists the synthesized output row so a cache
            // hit still records the attempt; dry leaves saving to the caller.
            if mode == StepMode::Live {
                persist_output(storage.as_ref(), &block_output, claim_token).await?;
            }
            return Ok(block_output);
        }
    }

    // Refuse stale/foreign claimed contexts before creating receipt ownership
    // metadata, including on fresh blocks without memoization or cache reads.
    if let Some(token) = claim_token
        && !storage
            .verify_instance_claim(exec.instance_id, &exec.tenant_id, token)
            .await?
    {
        return Err(EngineError::ClaimLost {
            instance_id: exec.instance_id,
        });
    }

    let selection = match selection {
        Some(selected) => selected,
        None => handlers.resolve_global(&exec.handler_name)?,
    };
    let handler = selection.handler();
    let deferred_effect = selection.deferred();
    let mut effect_guard = if exec.context.runtime.dry_run
        || (!deferred_effect && !crate::release_diff::handler_has_side_effects(&exec.handler_name))
    {
        None
    } else {
        let mut guard = crate::effect_guard::EffectGuard::prepare_with_claim(
            storage.as_ref(),
            &exec.tenant_id,
            exec.instance_id,
            &exec.block_id,
            &exec.handler_name,
            &exec.params,
            exec.attempt,
            exec.claim_token,
        )
        .await?;
        if !deferred_effect && let Some(guard) = &mut guard {
            guard.dispatch().await?;
        }
        guard
    };

    let effect_admission = if deferred_effect {
        effect_guard
            .as_ref()
            .map(|guard| guard.admission(Arc::clone(storage)))
    } else {
        None
    };

    let instance_id = exec.instance_id;
    let block_id = exec.block_id.clone();
    let attempt = exec.attempt;
    let timeout = exec.timeout;
    let cache_key = exec.cache_key;
    let output_schema = exec.output_schema;

    // Span around the handler invocation, exported via OTLP when the server
    // is configured with an endpoint. Structured handler events (e.g. the
    // `gen_ai.client.inference` event from `llm_call`) ride inside it.
    // Cardinality stays sane: identity fields only — no params, no outputs.
    let step_span = tracing::info_span!(
        "orch8.step",
        instance_id = %instance_id,
        block_id = %block_id,
        handler = %exec.handler_name,
        tenant_id = %exec.tenant_id,
        attempt = attempt,
    );

    let step_ctx = StepContext {
        effect_admission: effect_admission.clone(),
        claim_token,
        instance_id,
        tenant_id: exec.tenant_id,
        block_id: exec.block_id,
        params: exec.params,
        context: Arc::new(exec.context),
        attempt,
        storage: Arc::clone(storage),
        wait_for_input: exec.wait_for_input,
    };

    // Durable preparation/dispatch can wait on storage. Recheck afterward,
    // inside the timeout and before calling even the handler's future factory.
    let handler_fut = async move {
        step_ctx.verify_claim().await?;
        handler(step_ctx).await
    }
    .instrument(step_span);
    let result = if let Some(dur) = timeout {
        let Ok(result) = tokio::time::timeout(dur, handler_fut).await else {
            if let Some(mut guard) = effect_guard.take() {
                if effect_admission
                    .as_ref()
                    .is_some_and(crate::effect_guard::EffectAdmission::is_admitted)
                {
                    guard.refresh().await?;
                }
                guard.mark_unknown().await?;
            }
            return Err(EngineError::StepTimeout {
                block_id,
                timeout: dur,
            });
        };
        result
    } else {
        handler_fut.await
    };

    if let Some(admission) = &effect_admission {
        if let Some(error) = admission.take_failure() {
            return Err(error);
        }
        if admission.is_admitted()
            && let Some(guard) = &mut effect_guard
        {
            guard.refresh().await?;
        }
    }
    match result {
        Ok(output) => {
            if let Some(guard) = effect_guard.take() {
                guard.commit(&output).await?;
            }
            validate_output_schema(output_schema.as_ref(), &output, instance_id, &block_id)?;

            // Save to cache if cache_key is set.
            if let Some(ref ck) = cache_key {
                let prefixed_key = format!("_cache:{ck}");
                let saved = if let Some(token) = claim_token {
                    async {
                        storage
                            .resources()?
                            .set_instance_kv_claimed(instance_id, &prefixed_key, &output, token)
                            .await
                    }
                    .await
                } else {
                    async {
                        storage
                            .resources()?
                            .set_instance_kv(instance_id, &prefixed_key, &output)
                            .await
                    }
                    .await
                    .map(|()| true)
                };
                if matches!(saved, Ok(false)) {
                    return Err(EngineError::ClaimLost { instance_id });
                }
                if let Err(e) = saved {
                    warn!(
                        instance_id = %instance_id,
                        cache_key = %ck,
                        error = %e,
                        "failed to save step output to cache"
                    );
                }
            }

            let output_size =
                u32::try_from(json_byte_size(&output).unwrap_or(0)).unwrap_or(u32::MAX);

            let block_output = BlockOutput {
                id: Uuid::now_v7(),
                instance_id,
                block_id,
                output,
                output_ref: None,
                output_size,
                attempt: u16::try_from(attempt).unwrap_or(u16::MAX),
                created_at: Utc::now(),
            };
            let block_output = maybe_externalize(
                storage.as_ref(),
                block_output,
                exec.externalize_threshold,
                claim_token,
            )
            .await?;

            // Mode branch: live persists the output row here; dry returns it
            // for the caller to save atomically with its state transition.
            if mode == StepMode::Live {
                persist_output(storage.as_ref(), &block_output, claim_token).await?;
            }

            info!(
                instance_id = %instance_id,
                output_size = output_size,
                externalized = block_output.output_ref.is_some(),
                "step completed successfully"
            );

            Ok(block_output)
        }
        Err(StepError::ClaimLost) => Err(EngineError::ClaimLost { instance_id }),
        Err(step_err) => {
            if let Some(guard) = effect_guard.take() {
                guard.mark_unknown().await?;
            }
            warn!(
                instance_id = %instance_id,
                attempt = attempt,
                error = %step_err,
                "step execution failed"
            );
            Err(map_step_error(step_err, instance_id, &block_id))
        }
    }
}

/// If output exceeds the externalization threshold, store the payload in
/// `externalized_state` and replace the output with a reference marker.
async fn maybe_externalize(
    storage: &dyn StorageBackend,
    mut row: BlockOutput,
    threshold: u32,
    claim_token: Option<chrono::DateTime<Utc>>,
) -> Result<BlockOutput, EngineError> {
    if threshold > 0 && row.output_size > threshold {
        // Outputs are append-only history. A block can run repeatedly with the
        // same retry number (for example in a loop), so key by output identity.
        let ref_key = format!("{}:{}:{}", row.instance_id, row.block_id.as_str(), row.id);
        if let Some(token) = claim_token {
            if !async {
                storage
                    .resources()?
                    .save_externalized_state_claimed(row.instance_id, &ref_key, &row.output, token)
                    .await
            }
            .await?
            {
                return Err(EngineError::ClaimLost {
                    instance_id: row.instance_id,
                });
            }
        } else {
            async {
                storage
                    .resources()?
                    .save_externalized_state(row.instance_id, &ref_key, &row.output)
                    .await
            }
            .await?;
        }
        row.output = serde_json::json!({"_externalized": true, "_ref": ref_key});
        row.output_ref = Some(ref_key);
        row.created_at = Utc::now();
    }
    Ok(row)
}

fn map_step_error(err: StepError, instance_id: InstanceId, block_id: &BlockId) -> EngineError {
    match err {
        StepError::ClaimLost => EngineError::ClaimLost { instance_id },
        StepError::Retryable { message, details } => EngineError::StepFailed {
            instance_id,
            block_id: block_id.clone(),
            message,
            retryable: true,
            details,
        },
        StepError::Permanent { message, details } => EngineError::StepFailed {
            instance_id,
            block_id: block_id.clone(),
            message,
            retryable: false,
            details,
        },
    }
}

/// Evaluate the conditional retry policy (`retry_if` / `non_retryable_codes`)
/// against the current error. Returns `true` if the retry should proceed,
/// `false` if the error should be treated as permanent.
pub fn should_retry(
    retry: &orch8_types::sequence::RetryPolicy,
    error_message: &str,
    error_details: Option<&serde_json::Value>,
    context: &orch8_types::context::ExecutionContext,
    outputs: &serde_json::Value,
) -> bool {
    if let Some(codes) = &retry.non_retryable_codes
        && let Some(details) = error_details
    {
        // Handlers vary in what they call the discriminator: HTTP-based
        // handlers (`http_request`, ActivePieces sidecar) set a numeric
        // `status`, while others may set a string `error_code`/`code`.
        // Check all three so `non_retryable_codes: ["404", "429"]`
        // matches an HTTP handler's `details.status` without requiring
        // every handler to also duplicate it under `error_code`.
        let candidates = [
            details.get("error_code"),
            details.get("code"),
            details.get("status"),
        ];
        let matched = candidates.into_iter().flatten().any(|v| {
            if let Some(s) = v.as_str() {
                codes.iter().any(|c| c == s)
            } else {
                let as_str = v.to_string();
                codes.iter().any(|c| c == &as_str)
            }
        });
        if matched {
            return false;
        }
    }

    if let Some(expr) = &retry.retry_if {
        let mut eval_ctx = context.clone();
        let error_obj = match error_details {
            Some(d) => serde_json::json!({
                "message": error_message,
                "details": d,
            }),
            None => serde_json::json!({
                "message": error_message,
            }),
        };
        // `context.data` defaults to `Value::Null` and is not guaranteed to be
        // an object (a caller can supply any JSON value as instance context),
        // so coerce non-object data into an empty object before merging in
        // `_error` rather than risking a panic on `.as_object_mut()`.
        if !eval_ctx.data.is_object() {
            eval_ctx.data = serde_json::json!({});
        }
        eval_ctx
            .data
            .as_object_mut()
            .expect("just coerced to an object above")
            .insert("_error".into(), error_obj);
        return crate::expression::evaluate_condition(expr, &eval_ctx, outputs);
    }

    true
}

/// Calculate the backoff duration for a given retry attempt.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss
)]
pub fn calculate_backoff(
    attempt: u32,
    initial_backoff: Duration,
    max_backoff: Duration,
    multiplier: f64,
) -> Duration {
    if attempt == 0 || initial_backoff.is_zero() {
        return initial_backoff.min(max_backoff);
    }
    let initial_ms = initial_backoff.as_millis() as f64;
    let max_ms = max_backoff.as_millis() as f64;
    // All u32 attempts are exactly representable as f64. Capping the
    // exponent at 63 silently freezes slowly growing retry schedules.
    let backoff_ms = (initial_ms * multiplier.powf(f64::from(attempt))).min(max_ms);
    Duration::from_millis(backoff_ms.max(0.0) as u64)
}

/// Calculate exponential retry backoff with bounded jitter. The deterministic
/// base remains available for planning/tests, while scheduling uses this
/// variant so simultaneous provider failures do not retry in lockstep.
pub fn calculate_backoff_with_jitter(
    attempt: u32,
    initial_backoff: Duration,
    max_backoff: Duration,
    multiplier: f64,
) -> Duration {
    let base = calculate_backoff(attempt, initial_backoff, max_backoff, multiplier);
    crate::scheduling::delay::apply_percentage_jitter(base, max_backoff, 80, 120)
}

pub(crate) fn schedule_retry(
    policy: &orch8_types::sequence::RetryPolicy,
    attempt: u32,
    details: Option<&serde_json::Value>,
    now: chrono::DateTime<chrono::Utc>,
) -> (Duration, chrono::DateTime<chrono::Utc>) {
    use orch8_types::sequence::RetryJitter;
    use rand::RngExt as _;

    let base = calculate_backoff(
        attempt,
        policy.initial_backoff,
        policy.max_backoff,
        policy.backoff_multiplier,
    );
    let backoff = match policy.jitter {
        RetryJitter::Legacy => {
            crate::scheduling::delay::apply_percentage_jitter(base, policy.max_backoff, 80, 120)
        }
        RetryJitter::None => base,
        RetryJitter::Full => {
            let micros = u64::try_from(base.as_micros()).unwrap_or(u64::MAX);
            Duration::from_micros(rand::rng().random_range(0..=micros))
        }
    };
    let backoff = honor_retry_after(backoff, details);
    (backoff, crate::scheduler::clamped_fire_at(now, backoff))
}

pub(crate) fn workflow_error_name(details: Option<&serde_json::Value>) -> &str {
    details
        .into_iter()
        .flat_map(|details| {
            ["error_code", "code", "Error", "error"]
                .into_iter()
                .filter_map(|key| details.get(key))
        })
        .filter_map(serde_json::Value::as_str)
        .find(|value| !value.is_empty() && value.len() <= 256)
        .unwrap_or("States.TaskFailed")
}

pub(crate) type RetryCounts = std::collections::BTreeMap<usize, u32>;

pub(crate) async fn read_retry_counts(
    storage: &dyn orch8_storage::StorageBackend,
    instance: orch8_types::ids::InstanceId,
    block: &orch8_types::ids::BlockId,
    policy: Option<&orch8_types::sequence::RetryPolicy>,
) -> Result<RetryCounts, EngineError> {
    if policy.is_none_or(|policy| policy.rules.is_empty()) {
        return Ok(RetryCounts::new());
    }
    let mut previous = storage.get_block_output(instance, block).await?;
    let counts = previous
        .as_mut()
        .filter(|row| {
            matches!(
                row.output_ref.as_deref(),
                Some("__retry__" | "__in_progress__")
            )
        })
        .and_then(|row| row.output.as_object_mut()?.remove("_retry_counts"));
    counts.map_or_else(
        || Ok(RetryCounts::new()),
        |counts| {
            serde_json::from_value(counts).map_err(|error| {
                orch8_types::error::StorageError::Query(format!(
                    "invalid persisted retry counts: {error}"
                ))
                .into()
            })
        },
    )
}

pub(crate) fn choose_retry(
    policy: &orch8_types::sequence::RetryPolicy,
    attempt: u32,
    message: &str,
    details: Option<&serde_json::Value>,
    context: &orch8_types::context::ExecutionContext,
    now: chrono::DateTime<chrono::Utc>,
    counts: &mut RetryCounts,
) -> Option<(Duration, chrono::DateTime<chrono::Utc>)> {
    let (selected, rule, retries) = if policy.rules.is_empty() {
        (policy, None, attempt)
    } else {
        let (index, selected) = policy.matching_rule(workflow_error_name(details))?;
        (
            selected,
            Some(index),
            counts.get(&index).copied().unwrap_or(0),
        )
    };
    if retries >= selected.max_attempts
        || !should_retry(
            selected,
            message,
            details,
            context,
            &serde_json::Value::Null,
        )
    {
        return None;
    }
    if let Some(index) = rule {
        counts.insert(index, retries + 1);
    }
    Some(schedule_retry(selected, retries, details, now))
}

/// Floor a retry back-off at the `Retry-After` hint a handler put into its
/// error details ([`crate::outbound::RETRY_AFTER_MS_KEY`], already capped at
/// [`crate::outbound::MAX_RETRY_AFTER`]), so a rate-limited step does not
/// retry sooner than the provider asked.
#[must_use]
pub fn honor_retry_after(backoff: Duration, details: Option<&serde_json::Value>) -> Duration {
    crate::outbound::retry_after_hint(details).map_or(backoff, |hint| backoff.max(hint))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_retry_budgets_are_independent_and_first_match_is_final() {
        use orch8_types::sequence::{NamedRetryRule, RetryJitter};
        let rule = |errors: &[&str], max_attempts, seconds| {
            let mut retry = base_retry();
            retry.max_attempts = max_attempts;
            retry.initial_backoff = Duration::from_secs(seconds);
            retry.max_backoff = Duration::from_secs(30);
            retry.backoff_multiplier = 2.0;
            retry.jitter = RetryJitter::None;
            NamedRetryRule {
                error_equals: errors.iter().map(|error| (*error).into()).collect(),
                retry,
            }
        };
        let mut policy = base_retry();
        policy.rules = vec![
            rule(&["A"], 1, 1),
            rule(&["B", "A"], 2, 4),
            rule(&["States.ALL"], 5, 9),
        ];
        let mut counts = RetryCounts::new();
        let now = chrono::Utc::now();
        let context = orch8_types::context::ExecutionContext::default();
        let mut retry = |code| {
            choose_retry(
                &policy,
                20,
                "failed",
                Some(&serde_json::json!({"error_code":code})),
                &context,
                now,
                &mut counts,
            )
            .map(|(delay, _)| delay.as_secs())
        };
        assert_eq!(retry("A"), Some(1));
        assert_eq!(retry("B"), Some(4));
        assert_eq!(retry("B"), Some(8));
        assert_eq!(retry("A"), None);
        assert_eq!(retry("B"), None);
        assert_eq!(retry("C"), Some(9));
        assert_eq!(retry("States.Runtime"), None);
        assert_eq!(counts.into_values().collect::<Vec<_>>(), [1, 2, 1]);
    }

    #[test]
    fn full_retry_jitter_samples_within_the_exponential_cap() {
        use orch8_types::sequence::RetryJitter;
        let mut retry = base_retry();
        retry.initial_backoff = Duration::from_secs(2);
        retry.max_backoff = Duration::from_secs(3);
        retry.jitter = RetryJitter::Full;
        let now = chrono::Utc::now();
        for _ in 0..100 {
            let (delay, deadline) = schedule_retry(&retry, 2, None, now);
            assert!(delay <= Duration::from_secs(3));
            assert_eq!(deadline, now + chrono::Duration::from_std(delay).unwrap());
        }
        retry.jitter = RetryJitter::None;
        assert_eq!(
            schedule_retry(&retry, 2, None, now).0,
            Duration::from_secs(3)
        );
    }

    #[tokio::test]
    async fn externalized_output_history_preserves_each_execution_payload() {
        use orch8_storage::testing::fixtures::SequenceBuilder;

        let engine = crate::testing::TestEngine::builder().build().await;
        let sequence = SequenceBuilder::new("output-history")
            .step("work", "noop")
            .build();
        let instance_id = engine.start(&sequence).await;
        let mut handlers = HandlerRegistry::new();
        handlers.register("noop", |ctx| async move { Ok(ctx.params) });
        let payloads = [
            serde_json::json!({"iteration": "first"}),
            serde_json::json!({"iteration": "second"}),
            serde_json::json!({"iteration": "third"}),
        ];
        for (index, payload) in payloads.iter().enumerate() {
            let output = execute_step_dry(
                &engine.storage,
                &handlers,
                StepExecParams {
                    claim_token: None,
                    instance_id,
                    tenant_id: TenantId::unchecked("default"),
                    block_id: BlockId::new("work"),
                    handler_name: "noop".into(),
                    params: payload.clone(),
                    context: orch8_types::context::ExecutionContext::default(),
                    // Repeated loop iterations can have the same attempt.
                    attempt: u32::from(index == 1),
                    timeout: None,
                    externalize_threshold: 1,
                    wait_for_input: None,
                    cache_key: None,
                    output_schema: None,
                },
            )
            .await
            .unwrap();
            assert!(output.output_ref.is_some());
            engine.storage.save_block_output(&output).await.unwrap();
        }
        let history = engine.storage.get_all_outputs(instance_id).await.unwrap();
        assert_eq!(history.len(), payloads.len());
        for (output, payload) in history.iter().zip(&payloads) {
            let reference = output.output_ref.as_deref().unwrap();
            assert_eq!(output.output["_ref"], reference);
            assert_eq!(
                async {
                    engine
                        .storage
                        .resources()?
                        .get_externalized_state(instance_id, reference)
                        .await
                }
                .await
                .unwrap(),
                Some(payload.clone()),
                "later executions must not overwrite the payload of an older output"
            );
        }
    }

    #[test]
    fn retry_after_hint_floors_the_backoff() {
        let details = serde_json::json!({ "status": 429, "retry_after_ms": 7000 });
        assert_eq!(
            honor_retry_after(Duration::from_secs(1), Some(&details)),
            Duration::from_secs(7)
        );
        assert_eq!(
            honor_retry_after(Duration::from_secs(30), Some(&details)),
            Duration::from_secs(30)
        );
        assert_eq!(
            honor_retry_after(Duration::from_secs(1), None),
            Duration::from_secs(1)
        );
    }

    #[test]
    fn backoff_first_attempt_respects_maximum() {
        assert_eq!(
            calculate_backoff(0, Duration::from_secs(10), Duration::from_secs(2), 2.0),
            Duration::from_secs(2)
        );
    }

    #[test]
    fn zero_backoff_stays_zero_even_when_exponent_overflows() {
        assert_eq!(
            calculate_backoff(u32::MAX, Duration::ZERO, Duration::from_secs(60), 2.0),
            Duration::ZERO
        );
    }

    #[test]
    fn backoff_continues_growing_after_sixty_three_attempts() {
        let initial = Duration::from_secs(1);
        let maximum = Duration::from_secs(60);
        let earlier = calculate_backoff(63, initial, maximum, 1.01);
        let later = calculate_backoff(100, initial, maximum, 1.01);
        assert!(later > earlier);
        assert!(later >= Duration::from_millis(2700));
        assert!(later <= Duration::from_millis(2710));
        assert_eq!(calculate_backoff(u32::MAX, initial, maximum, 1.01), maximum);
    }

    #[test]
    fn backoff_exponential() {
        let initial = Duration::from_secs(1);
        let max = Duration::from_secs(60);
        let multiplier = 2.0;

        assert_eq!(
            calculate_backoff(0, initial, max, multiplier),
            Duration::from_secs(1)
        );
        assert_eq!(
            calculate_backoff(1, initial, max, multiplier),
            Duration::from_secs(2)
        );
        assert_eq!(
            calculate_backoff(2, initial, max, multiplier),
            Duration::from_secs(4)
        );
        assert_eq!(
            calculate_backoff(3, initial, max, multiplier),
            Duration::from_secs(8)
        );
    }

    #[test]
    fn retry_backoff_jitter_is_bounded_and_varies() {
        let samples = (0..128)
            .map(|_| {
                calculate_backoff_with_jitter(
                    0,
                    Duration::from_secs(1),
                    Duration::from_secs(60),
                    2.0,
                )
            })
            .collect::<std::collections::HashSet<_>>();
        assert!(samples.len() > 1, "jitter must de-correlate retries");
        assert!(samples.iter().all(|sample| {
            *sample >= Duration::from_millis(800) && *sample <= Duration::from_millis(1200)
        }));
    }

    #[test]
    fn retry_backoff_jitter_never_exceeds_maximum() {
        let maximum = Duration::from_secs(10);
        for _ in 0..1_000 {
            let value = calculate_backoff_with_jitter(20, Duration::from_secs(1), maximum, 2.0);
            assert!(value <= maximum, "{value:?} exceeded {maximum:?}");
        }
    }

    #[test]
    fn validate_output_schema_none_always_passes() {
        let output = serde_json::json!({"any": "thing"});
        let result = validate_output_schema(None, &output, InstanceId::new(), &BlockId::new("s1"));
        assert!(result.is_ok());
    }

    #[test]
    fn compiled_schema_validator_caches_by_schema_content() {
        // Unique schema so this test is independent of cache entries from
        // other tests running in the same process.
        let schema = serde_json::json!({
            "$id": format!("https://test.invalid/{}", Uuid::new_v4()),
            "type": "object",
            "properties": {"score": {"type": "number"}},
            "required": ["score"]
        });
        let first = compiled_schema_validator(&schema).expect("schema compiles");
        let second = compiled_schema_validator(&schema).expect("schema compiles");
        // Second call must return the cached compilation, not a new one.
        assert!(Arc::ptr_eq(&first, &second));

        // Results through the cache are unchanged: conforming passes,
        // non-conforming fails with the same permanent error as before.
        let ok = validate_output_schema(
            Some(&schema),
            &serde_json::json!({"score": 42}),
            InstanceId::new(),
            &BlockId::new("s1"),
        );
        assert!(ok.is_ok());
        let bad = validate_output_schema(
            Some(&schema),
            &serde_json::json!({"score": "nope"}),
            InstanceId::new(),
            &BlockId::new("s1"),
        );
        let err = bad.unwrap_err();
        assert!(matches!(
            err,
            EngineError::StepFailed {
                retryable: false,
                ..
            }
        ));
    }

    #[test]
    fn validate_output_schema_conforming_output_passes() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {"score": {"type": "number"}},
            "required": ["score"]
        });
        let output = serde_json::json!({"score": 42});
        let result = validate_output_schema(
            Some(&schema),
            &output,
            InstanceId::new(),
            &BlockId::new("s1"),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn validate_output_schema_non_conforming_output_returns_permanent_error() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {"score": {"type": "number"}},
            "required": ["score"]
        });
        let output = serde_json::json!({"score": "not a number"});
        let result = validate_output_schema(
            Some(&schema),
            &output,
            InstanceId::new(),
            &BlockId::new("s1"),
        );
        let err = result.unwrap_err();
        match err {
            EngineError::StepFailed {
                retryable, message, ..
            } => {
                assert!(!retryable, "schema violation must be permanent");
                assert!(message.contains("output_schema validation"), "{message}");
            }
            other => panic!("expected StepFailed, got {other:?}"),
        }
    }

    #[test]
    fn validate_output_schema_missing_required_field() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["name", "age"]
        });
        let output = serde_json::json!({"name": "Alice"});
        let result = validate_output_schema(
            Some(&schema),
            &output,
            InstanceId::new(),
            &BlockId::new("s1"),
        );
        let err = result.unwrap_err();
        match err {
            EngineError::StepFailed { message, .. } => {
                assert!(
                    message.contains("age") || message.contains("required"),
                    "{message}"
                );
            }
            other => panic!("expected StepFailed, got {other:?}"),
        }
    }

    #[test]
    fn validate_output_schema_malformed_schema_returns_error() {
        let schema = serde_json::json!({"type": "not_a_real_type"});
        let output = serde_json::json!({"x": 1});
        let result = validate_output_schema(
            Some(&schema),
            &output,
            InstanceId::new(),
            &BlockId::new("s1"),
        );
        // jsonschema may either reject the schema at compile time (StepFailed with "not a valid JSON Schema")
        // or validate successfully depending on the implementation. Either way should not panic.
        // With "not_a_real_type", jsonschema::validator_for will fail.
        let err = result.unwrap_err();
        match err {
            EngineError::StepFailed {
                retryable, message, ..
            } => {
                assert!(!retryable);
                assert!(message.contains("not a valid JSON Schema"), "{message}");
            }
            other => panic!("expected StepFailed, got {other:?}"),
        }
    }

    #[test]
    fn validate_output_schema_additional_properties_allowed_by_default() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {"a": {"type": "number"}}
        });
        let output = serde_json::json!({"a": 1, "b": "extra"});
        let result = validate_output_schema(
            Some(&schema),
            &output,
            InstanceId::new(),
            &BlockId::new("s1"),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn validate_output_schema_strict_additional_properties_rejects_extras() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {"a": {"type": "number"}},
            "additionalProperties": false
        });
        let output = serde_json::json!({"a": 1, "b": "extra"});
        let result = validate_output_schema(
            Some(&schema),
            &output,
            InstanceId::new(),
            &BlockId::new("s1"),
        );
        assert!(result.is_err());
    }

    #[test]
    fn backoff_caps_at_max() {
        let initial = Duration::from_secs(1);
        let max = Duration::from_secs(10);
        let multiplier = 2.0;

        assert_eq!(
            calculate_backoff(10, initial, max, multiplier),
            Duration::from_secs(10)
        );
    }

    /// Asserts the `orch8.step` span (exported via OTLP when the server has an
    /// endpoint configured) wraps handler invocation and carries the expected
    /// identity fields. Span emission is asserted via a tracing test layer
    /// rather than `opentelemetry_sdk`'s in-memory exporter — wiring the OpenTelemetry
    /// bridge into orch8-engine's dev-deps just for this would drag the whole
    /// opentelemetry stack into the engine's test build for no extra signal:
    /// the tracing span IS the unit the OTLP layer exports.
    #[tokio::test]
    async fn execute_step_dry_emits_orch8_step_span_around_handler() {
        use std::collections::HashMap;
        use std::sync::Mutex;

        use tracing::instrument::WithSubscriber;
        use tracing_subscriber::layer::SubscriberExt;

        #[derive(Clone, Default)]
        struct SpanCapture {
            spans: Arc<Mutex<Vec<HashMap<String, String>>>>,
        }

        struct FieldVisitor(HashMap<String, String>);
        impl tracing::field::Visit for FieldVisitor {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0
                    .insert(field.name().to_string(), format!("{value:?}"));
            }
        }

        impl<S> tracing_subscriber::Layer<S> for SpanCapture
        where
            S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
        {
            fn on_new_span(
                &self,
                attrs: &tracing::span::Attributes<'_>,
                _id: &tracing::span::Id,
                _ctx: tracing_subscriber::layer::Context<'_, S>,
            ) {
                if attrs.metadata().name() == "orch8.step" {
                    let mut visitor = FieldVisitor(HashMap::new());
                    attrs.record(&mut visitor);
                    self.spans.lock().unwrap().push(visitor.0);
                }
            }
        }

        let capture = SpanCapture::default();

        let storage: Arc<dyn orch8_storage::StorageBackend> = Arc::new(
            orch8_storage::sqlite::SqliteStorage::in_memory()
                .await
                .unwrap(),
        );
        let mut handlers = HandlerRegistry::new();
        handlers.register("mock_step", |_ctx| async {
            Ok(serde_json::json!({"ok": true}))
        });

        let exec = |instance_id| StepExecParams {
            claim_token: None,
            instance_id,
            tenant_id: TenantId::unchecked("tenant-a"),
            block_id: BlockId::new("step-1"),
            handler_name: "mock_step".into(),
            params: serde_json::json!({}),
            context: orch8_types::context::ExecutionContext::default(),
            attempt: 0,
            timeout: None,
            externalize_threshold: 0,
            wait_for_input: None,
            cache_key: None,
            output_schema: None,
        };

        // tracing-core caches each callsite's interest process-wide. While a
        // single dispatcher is live (this test's scoped one), a callsite
        // registered for the first time on another test thread computes its
        // interest from *that thread's* default dispatcher only — none — and
        // caches `never` process-wide, so this test's span is never created
        // (the flake seen under full-workspace parallel load). A stale
        // `never` observed here means that registration has completed:
        // rebuilding the cache from inside this test's dispatcher scope
        // re-derives the interest with it included, and the second run is
        // deterministic.
        let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture.clone()));
        let mut output = None;
        for _ in 0..2 {
            capture.spans.lock().unwrap().clear();
            // A subscriber-cache retry is a separate probe execution. The
            // previous probe's effect is already committed even if tracing
            // missed its span, so it must keep its own instance identity.
            let instance = orch8_storage::testing::fixtures::InstanceBuilder::new(
                "tenant-a",
                "default",
                orch8_types::ids::SequenceId::new(),
            )
            .state(orch8_types::instance::InstanceState::Running)
            .build();
            storage.create_instance(&instance).await.unwrap();
            let instance_id = instance.id;
            let run = execute_step_dry(&storage, &handlers, exec(instance_id))
                .with_subscriber(dispatch.clone())
                .await
                .unwrap();
            output = Some((instance_id, run));
            if !capture.spans.lock().unwrap().is_empty() {
                break;
            }
            tracing::dispatcher::with_default(&dispatch, tracing::callsite::rebuild_interest_cache);
        }
        let (instance_id, output) = output.expect("ran");
        assert_eq!(output.output["ok"], true);

        let spans = capture.spans.lock().unwrap();
        assert_eq!(spans.len(), 1, "expected exactly one orch8.step span");
        let fields = &spans[0];
        assert_eq!(fields.get("handler").map(String::as_str), Some("mock_step"));
        assert_eq!(
            fields.get("tenant_id").map(String::as_str),
            Some("tenant-a")
        );
        assert_eq!(fields.get("block_id").map(String::as_str), Some("step-1"));
        assert_eq!(fields.get("attempt").map(String::as_str), Some("0"));
        assert_eq!(
            fields.get("instance_id").cloned(),
            Some(instance_id.to_string())
        );
    }

    // --- should_retry (conditional retry policies) ---

    fn base_retry() -> orch8_types::sequence::RetryPolicy {
        orch8_types::sequence::RetryPolicy {
            max_attempts: 5,
            jitter: orch8_types::sequence::RetryJitter::Legacy,
            rules: Vec::new(),
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(10),
            backoff_multiplier: 2.0,
            retry_if: None,
            non_retryable_codes: None,
        }
    }

    fn empty_context() -> orch8_types::context::ExecutionContext {
        orch8_types::context::ExecutionContext::default()
    }

    #[test]
    fn should_retry_true_when_no_conditions_configured() {
        let retry = base_retry();
        assert!(should_retry(
            &retry,
            "boom",
            None,
            &empty_context(),
            &serde_json::Value::Null,
        ));
    }

    #[test]
    fn should_retry_true_when_retry_if_evaluates_truthy() {
        let mut retry = base_retry();
        retry.retry_if = Some("contains(_error.message, \"timeout\")".into());
        assert!(should_retry(
            &retry,
            "connection timeout",
            None,
            &empty_context(),
            &serde_json::Value::Null,
        ));
    }

    #[test]
    fn should_retry_false_when_retry_if_evaluates_falsy() {
        let mut retry = base_retry();
        retry.retry_if = Some("contains(_error.message, \"timeout\")".into());
        assert!(!should_retry(
            &retry,
            "permission denied",
            None,
            &empty_context(),
            &serde_json::Value::Null,
        ));
    }

    #[test]
    fn should_retry_retry_if_sees_error_details() {
        let mut retry = base_retry();
        retry.retry_if = Some("_error.details.status == 503".into());
        let details = serde_json::json!({"status": 503});
        assert!(should_retry(
            &retry,
            "service unavailable",
            Some(&details),
            &empty_context(),
            &serde_json::Value::Null,
        ));

        let details_ok = serde_json::json!({"status": 400});
        assert!(!should_retry(
            &retry,
            "bad request",
            Some(&details_ok),
            &empty_context(),
            &serde_json::Value::Null,
        ));
    }

    #[test]
    fn should_retry_retry_if_sees_instance_data() {
        let mut retry = base_retry();
        retry.retry_if = Some("data.allow_retry == true".into());
        let mut ctx = empty_context();
        ctx.data = serde_json::json!({"allow_retry": true});
        assert!(should_retry(
            &retry,
            "boom",
            None,
            &ctx,
            &serde_json::Value::Null,
        ));

        ctx.data = serde_json::json!({"allow_retry": false});
        assert!(!should_retry(
            &retry,
            "boom",
            None,
            &ctx,
            &serde_json::Value::Null,
        ));
    }

    #[test]
    fn should_retry_non_object_context_data_does_not_panic() {
        let mut retry = base_retry();
        retry.retry_if = Some("contains(_error.message, \"x\")".into());
        let mut ctx = empty_context();
        ctx.data = serde_json::Value::String("not an object".into());
        // Must not panic even though context.data isn't an object.
        let _ = should_retry(&retry, "xyz", None, &ctx, &serde_json::Value::Null);
    }

    #[test]
    fn should_retry_false_when_error_code_in_non_retryable_list() {
        let mut retry = base_retry();
        retry.non_retryable_codes = Some(vec!["INVALID_INPUT".into(), "AUTH_FAILED".into()]);
        let details = serde_json::json!({"error_code": "AUTH_FAILED"});
        assert!(!should_retry(
            &retry,
            "unauthorized",
            Some(&details),
            &empty_context(),
            &serde_json::Value::Null,
        ));
    }

    #[test]
    fn should_retry_true_when_error_code_not_in_non_retryable_list() {
        let mut retry = base_retry();
        retry.non_retryable_codes = Some(vec!["INVALID_INPUT".into()]);
        let details = serde_json::json!({"error_code": "RATE_LIMITED"});
        assert!(should_retry(
            &retry,
            "too many requests",
            Some(&details),
            &empty_context(),
            &serde_json::Value::Null,
        ));
    }

    #[test]
    fn should_retry_non_retryable_codes_checks_code_alias() {
        let mut retry = base_retry();
        retry.non_retryable_codes = Some(vec!["FATAL".into()]);
        let details = serde_json::json!({"code": "FATAL"});
        assert!(!should_retry(
            &retry,
            "unrecoverable",
            Some(&details),
            &empty_context(),
            &serde_json::Value::Null,
        ));
    }

    #[test]
    fn should_retry_non_retryable_codes_with_no_details_falls_through() {
        let mut retry = base_retry();
        retry.non_retryable_codes = Some(vec!["FATAL".into()]);
        // No details supplied — the denylist can't match, so retry proceeds.
        assert!(should_retry(
            &retry,
            "unrecoverable",
            None,
            &empty_context(),
            &serde_json::Value::Null,
        ));
    }

    #[test]
    fn should_retry_non_retryable_codes_wins_over_retry_if() {
        let mut retry = base_retry();
        retry.non_retryable_codes = Some(vec!["FATAL".into()]);
        // retry_if alone would say "retry", but the denylist takes priority.
        retry.retry_if = Some("true".into());
        let details = serde_json::json!({"error_code": "FATAL"});
        assert!(!should_retry(
            &retry,
            "unrecoverable",
            Some(&details),
            &empty_context(),
            &serde_json::Value::Null,
        ));
    }
}
